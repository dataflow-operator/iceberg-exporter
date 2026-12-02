package monitoring

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestPrometheusRules(t *testing.T) {
	path := filepath.Join(repoRoot(t), "deploy", "prometheus", "iceberg.rules.yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var file ruleFile
	if err := yaml.Unmarshal(raw, &file); err != nil {
		t.Fatal(err)
	}
	if len(file.Groups) != 1 || file.Groups[0].Name != "iceberg" {
		t.Fatalf("groups = %+v", file.Groups)
	}
	rules := map[string]rule{}
	var alerts []rule
	for _, r := range file.Groups[0].Rules {
		switch {
		case r.Record != "":
			rules[r.Record] = r
		case r.Alert != "":
			rules[r.Alert] = r
			alerts = append(alerts, r)
		default:
			t.Fatalf("rule without record or alert: %+v", r)
		}
	}

	if got := rules["iceberg_rules:catalog_list_interval_seconds"].Expr; strings.TrimSpace(got) != "vector(60)" {
		t.Fatalf("list interval = %q", got)
	}
	if got := strings.TrimSpace(rules["iceberg_rules:catalog_list_max_age_seconds"].Expr); got != "3 * iceberg_rules:catalog_list_interval_seconds" {
		t.Fatalf("list max age = %q", got)
	}
	if got := strings.TrimSpace(rules["iceberg_rules:manifest_refresh_interval_seconds"].Expr); got != "vector(3600)" {
		t.Fatalf("manifest refresh = %q, want the exporter default of 1h", got)
	}
	if got := strings.TrimSpace(rules["iceberg_rules:manifest_cache_fresh_seconds"].Expr); got != "2 * iceberg_rules:manifest_refresh_interval_seconds" {
		t.Fatalf("cache fresh = %q", got)
	}

	page := map[string]string{
		"IcebergCatalogDown":         "5m",
		"IcebergExporterDown":        "5m",
		"IcebergCatalogScrapeErrors": "15m",
	}
	for name, dur := range page {
		assertAlert(t, rules, name, "page", dur)
	}
	if !strings.Contains(rules["IcebergCatalogDown"].Expr, "iceberg_catalog_up == 0") {
		t.Fatalf("catalog down expr: %s", rules["IcebergCatalogDown"].Expr)
	}
	if !strings.Contains(rules["IcebergExporterDown"].Expr, `up{job="iceberg-exporter"} == 0`) {
		t.Fatalf("exporter down expr: %s", rules["IcebergExporterDown"].Expr)
	}
	assertAlert(t, rules, "IcebergCatalogListStale", "page", "")
	if !strings.Contains(rules["IcebergCatalogListStale"].Expr, "iceberg_catalog_list_age_seconds") ||
		!strings.Contains(rules["IcebergCatalogListStale"].Expr, "iceberg_rules:catalog_list_max_age_seconds") {
		t.Fatalf("list stale expr: %s", rules["IcebergCatalogListStale"].Expr)
	}
	if !strings.Contains(rules["IcebergCatalogScrapeErrors"].Expr, "0.05") ||
		!strings.Contains(rules["IcebergCatalogScrapeErrors"].Expr, "iceberg_tables") {
		t.Fatalf("scrape error expr: %s", rules["IcebergCatalogScrapeErrors"].Expr)
	}

	assertAlert(t, rules, "IcebergManifestQueueGrowing", "warning", "30m")
	if !strings.Contains(rules["IcebergManifestQueueGrowing"].Expr, "deriv(iceberg_exporter_manifest_queue[15m]) > 0") {
		t.Fatalf("queue expr: %s", rules["IcebergManifestQueueGrowing"].Expr)
	}

	assertAlert(t, rules, "IcebergCatalogRefHeadStale", "warning", "15m")
	head := rules["IcebergCatalogRefHeadStale"].Expr
	if !strings.Contains(head, "iceberg_rules:ref_head_max_age_seconds") || !strings.Contains(head, "on (catalog, ref)") {
		t.Fatalf("head age alert must be opt-in per ref, got %s", head)
	}
	if strings.Contains(head, ">") && strings.Contains(head, "3600") {
		t.Fatalf("head age alert has a global threshold: %s", head)
	}

	assertAlert(t, rules, "IcebergTableMetadataRetention", "warning", "1h")
	retention := rules["IcebergTableMetadataRetention"].Expr
	if !strings.Contains(retention, "iceberg_table_snapshots > 1000") ||
		!strings.Contains(retention, "iceberg_table_metadata_log_entries > 100") ||
		!strings.Contains(retention, "unless on (catalog, ref, namespace, table)") ||
		!strings.Contains(retention, "iceberg_table_has_snapshot == 0") {
		t.Fatalf("retention expr: %s", retention)
	}

	assertAlert(t, rules, "IcebergTablePositionDeletes", "warning", "24h")
	pos := rules["IcebergTablePositionDeletes"].Expr
	if !strings.Contains(pos, "> 0.2") || !strings.Contains(pos, "iceberg_table_records > 1000000") {
		t.Fatalf("position delete expr: %s", pos)
	}
	if strings.Contains(pos, "manifest_cache_age") {
		t.Fatalf("position deletes come from snapshot summary, not the manifest cache: %s", pos)
	}

	for _, name := range []string{"IcebergTableSmallFiles", "IcebergTablePartitionSkew"} {
		expr := rules[name].Expr
		if !strings.Contains(expr, "iceberg_table_manifest_cache_age_seconds") ||
			!strings.Contains(expr, "< on() group_left()") ||
			!strings.Contains(expr, "iceberg_rules:manifest_cache_fresh_seconds") {
			t.Fatalf("%s must be gated on per-table cache age: %s", name, expr)
		}
		if strings.Contains(expr, "manifest_cache_age_seconds\n            >") || strings.Contains(expr, "manifest_cache_age_seconds >") {
			t.Fatalf("%s treats a stale cache as the table fault: %s", name, expr)
		}
	}
	assertAlert(t, rules, "IcebergTableSmallFiles", "warning", "6h")
	small := rules["IcebergTableSmallFiles"].Expr
	if !strings.Contains(small, "iceberg_table_small_files_ratio > 0.5") || !strings.Contains(small, "iceberg_table_data_files > 100") {
		t.Fatalf("small files expr: %s", small)
	}
	assertAlert(t, rules, "IcebergTablePartitionSkew", "warning", "1h")
	skew := rules["IcebergTablePartitionSkew"].Expr
	if !strings.Contains(skew, "iceberg_table_partition_skew_ratio > 10") || !strings.Contains(skew, "iceberg_table_partitions >= 10") {
		t.Fatalf("skew expr: %s", skew)
	}

	assertAlert(t, rules, "IcebergTableManifestCacheStale", "warning", "30m")
	stale := rules["IcebergTableManifestCacheStale"].Expr
	if !strings.Contains(stale, "iceberg_table_manifest_cache_age_seconds") ||
		!strings.Contains(stale, "> on() group_left()") ||
		!strings.Contains(stale, "iceberg_rules:manifest_cache_fresh_seconds") {
		t.Fatalf("stale cache expr: %s", stale)
	}

	for _, alert := range alerts {
		if strings.Contains(alert.Expr, "format_version") {
			t.Fatalf("format version is a dashboard list, not an alert: %s", alert.Alert)
		}
		if strings.Contains(alert.Expr, "iceberg_ref_tables_diverged") {
			t.Fatalf("branch divergence is a panel, not a default alert: %s", alert.Alert)
		}
		if strings.Contains(alert.Expr, "rate(") {
			t.Fatalf("alert %s uses rate()", alert.Alert)
		}
		if alert.Annotations["summary"] == "" || alert.Annotations["description"] == "" {
			t.Fatalf("alert %s is missing annotations", alert.Alert)
		}
	}

	if _, err := exec.LookPath("promtool"); err == nil {
		out, err := exec.Command("promtool", "check", "rules", path).CombinedOutput()
		if err != nil {
			t.Fatalf("promtool: %v\n%s", err, out)
		}
	}
}

func TestGrafanaDashboards(t *testing.T) {
	dir := filepath.Join(repoRoot(t), "deploy", "grafana", "dashboards")
	catalog := loadDashboard(t, filepath.Join(dir, "iceberg-catalog.json"))
	health := loadDashboard(t, filepath.Join(dir, "iceberg-table-health.json"))
	table := loadDashboard(t, filepath.Join(dir, "iceberg-table.json"))
	namespace := loadDashboard(t, filepath.Join(dir, "iceberg-namespace.json"))
	overview := loadDashboard(t, filepath.Join(dir, "iceberg-namespace-overview.json"))
	freshness := loadDashboard(t, filepath.Join(dir, "iceberg-freshness.json"))
	compaction := loadDashboard(t, filepath.Join(dir, "iceberg-compaction.json"))
	capacity := loadDashboard(t, filepath.Join(dir, "iceberg-capacity.json"))
	profile := loadDashboard(t, filepath.Join(dir, "iceberg-write-profile.json"))
	fleet := []dashboard{overview, freshness, compaction, capacity, profile}

	if catalog.UID != "iceberg-catalog" || health.UID != "iceberg-table-health" || table.UID != "iceberg-table" || namespace.UID != "iceberg-namespace" {
		t.Fatalf("uids: %s %s %s %s", catalog.UID, health.UID, table.UID, namespace.UID)
	}
	wantFleet := map[string]string{
		"iceberg-namespace-overview": "Iceberg: namespace",
		"iceberg-freshness":          "Iceberg: свежесть",
		"iceberg-compaction":         "Iceberg: компакция",
		"iceberg-capacity":           "Iceberg: рост",
		"iceberg-write-profile":      "Iceberg: профиль записи",
	}
	for _, dash := range fleet {
		if wantFleet[dash.UID] != dash.Title {
			t.Fatalf("fleet dashboard %s title %q", dash.UID, dash.Title)
		}
		if hasVariable(dash, "namespace") {
			t.Fatalf("%s groups by the kubernetes namespace", dash.UID)
		}
		if strings.Contains(strings.Join(exprs(dash), "\n"), "histogram_quantile") {
			t.Fatalf("%s quantiles the fleet", dash.UID)
		}
	}
	for _, dash := range []dashboard{catalog, health, table, namespace, overview, freshness, compaction, capacity, profile} {
		ref := variable(t, dash, "ref")
		if ref.Current.Value != "main" {
			t.Fatalf("%s ref default = %#v", dash.UID, ref.Current)
		}
		if variable(t, dash, "exported_namespace").Label != "namespace Iceberg" {
			t.Fatalf("%s exported_namespace label = %q", dash.UID, variable(t, dash, "exported_namespace").Label)
		}
		dash.eachPanel(func(panel dashPanel) {
			for _, target := range panel.Targets {
				if strings.Contains(target.LegendFormat, "{{namespace}}") {
					t.Fatalf("%s legend uses the kubernetes namespace label: %s", dash.UID, target.LegendFormat)
				}
				if strings.Contains(target.LegendFormat, "{{table}}") && target.LegendFormat != "{{exported_namespace}}.{{table}}" {
					t.Fatalf("%s table legend = %q", dash.UID, target.LegendFormat)
				}
			}
		})
		for _, expr := range exprs(dash) {
			if !strings.Contains(expr, "exported_namespace=") {
				t.Fatalf("%s expr missing exported_namespace: %s", dash.UID, expr)
			}
		}
	}
	for _, dash := range []dashboard{table, namespace} {
		if variable(t, dash, "namespace").Label != "namespace Kubernetes" {
			t.Fatalf("%s namespace label = %q", dash.UID, variable(t, dash, "namespace").Label)
		}
	}
	health.eachPanel(func(panel dashPanel) {
		for _, target := range panel.Targets {
			if !strings.Contains(target.Expr, "topk(20,") || target.LegendFormat != "{{exported_namespace}}.{{table}}" {
				continue
			}
			if !panelLinksTable(panel) {
				t.Fatalf("panel %q has no table data link", panel.Title)
			}
		}
	})
	if variable(t, table, "ref").Multi {
		t.Fatal("single-table ref variable selects many refs")
	}
	if variable(t, table, "table").Name != "table" || variable(t, table, "namespace").Name != "namespace" {
		t.Fatal("single-table dashboard is missing namespace or table")
	}

	catalogExpr := strings.Join(exprs(catalog), "\n")
	if !strings.Contains(catalogExpr, "sum_over_time(iceberg_catalog_commits_since_scrape") {
		t.Fatal("catalog dashboard does not sum commits over 1h")
	}
	for _, expr := range exprs(catalog) {
		if !strings.Contains(expr, "max by (") {
			t.Fatalf("catalog series are not collapsed: %s", expr)
		}
	}
	if strings.Contains(catalogExpr, "rate(") {
		t.Fatal("catalog dashboard uses rate()")
	}
	for _, metric := range []string{
		"iceberg_catalog_up",
		"iceberg_catalog_ref_head_age_seconds",
		"iceberg_catalog_list_age_seconds",
		"iceberg_tables",
		"iceberg_views",
		"iceberg_namespaces",
		"iceberg_ref_tables_diverged",
		"iceberg_exporter_manifest_queue",
		"iceberg_table_scrape_error",
	} {
		if !strings.Contains(catalogExpr, metric) {
			t.Fatalf("catalog dashboard missing %s", metric)
		}
	}

	healthExpr := strings.Join(exprs(health), "\n")
	if strings.Contains(healthExpr, "histogram_quantile") {
		t.Fatal("table health dashboard quantiles every table")
	}
	if !strings.Contains(healthExpr, "topk(20, max by (exported_namespace, catalog, ref, namespace, table) (iceberg_table_snapshot_age_seconds") {
		t.Fatal("snapshot age is not topk")
	}
	for _, expr := range exprs(health) {
		switch {
		case strings.Contains(expr, "sum by (content)"):
			if !strings.Contains(expr, "max by (exported_namespace, catalog, ref, namespace, table, content)") {
				t.Fatalf("manifest content sum counts replicas: %s", expr)
			}
		case strings.Contains(expr, "iceberg_ref_tables_diverged"):
			if !strings.Contains(expr, "max by (exported_namespace, catalog, ref, base_ref)") {
				t.Fatalf("diverged series are not collapsed: %s", expr)
			}
		case strings.Contains(expr, "count by (operation)"):
			if !strings.Contains(expr, "max by (exported_namespace, catalog, ref, namespace, table, operation)") {
				t.Fatalf("operation count is not collapsed: %s", expr)
			}
		case strings.Contains(expr, "sum by (exported_namespace, catalog, ref, namespace, table)"):
		default:
			if !strings.Contains(expr, "max by (exported_namespace, catalog, ref, namespace, table)") {
				t.Fatalf("health series are not collapsed: %s", expr)
			}
		}
	}
	for _, piece := range []string{
		"iceberg_table_files_size_bytes",
		"clamp_min(iceberg_table_data_files",
		"delta(iceberg_table_records",
		"iceberg_table_position_deletes",
		"iceberg_table_equality_deletes",
		"iceberg_table_snapshots",
		"iceberg_table_metadata_log_entries",
		"iceberg_table_manifests",
		"iceberg_table_format_version",
		"iceberg_table_last_snapshot_info",
		"iceberg_table_has_snapshot",
		"iceberg_ref_tables_diverged",
	} {
		if !strings.Contains(healthExpr, piece) {
			t.Fatalf("health dashboard missing %s", piece)
		}
	}
	if !strings.Contains(healthExpr, "== 0") {
		t.Fatal("health dashboard has no empty-table filter")
	}
	empty := health.panelByTitle(t, "Пустые таблицы")
	if empty.Type != "barchart" || len(empty.Targets) != 1 ||
		!strings.Contains(empty.Targets[0].Expr, "count by (exported_namespace)") ||
		!strings.Contains(empty.Targets[0].Expr, "== 0") {
		t.Fatalf("empty tables panel = %s %s", empty.Type, empty.Targets[0].Expr)
	}
	unpartitioned := health.panelByTitle(t, "Непартиционированные, top 20")
	if unpartitioned.Type != "barchart" || len(unpartitioned.Targets) != 1 {
		t.Fatalf("unpartitioned panel = %s targets %d", unpartitioned.Type, len(unpartitioned.Targets))
	}
	unpartitionedExpr := unpartitioned.Targets[0].Expr
	for _, piece := range []string{
		"topk(20,",
		"max by (exported_namespace, catalog, ref, namespace, table)",
		"iceberg_table_files_size_bytes",
		"iceberg_table_partition_fields",
		"== 0",
		`exported_namespace=~"$exported_namespace"`,
	} {
		if !strings.Contains(unpartitionedExpr, piece) {
			t.Fatalf("unpartitioned top missing %s: %s", piece, unpartitionedExpr)
		}
	}
	if unpartitioned.Targets[0].LegendFormat != "{{exported_namespace}}.{{table}}" || !panelLinksTable(unpartitioned) {
		t.Fatal("unpartitioned top lost the table legend or data link")
	}

	summary := overview.panelByTitle(t, "Сводка по namespace")
	if summary.Type != "table" {
		t.Fatalf("namespace summary type %s", summary.Type)
	}
	summaryByRef := map[string]string{}
	for _, target := range summary.Targets {
		summaryByRef[target.RefID] = target.Expr
	}
	for _, refID := range []string{"files", "avg", "snapshots", "smallshare"} {
		expr, ok := summaryByRef[refID]
		if !ok {
			t.Fatalf("namespace summary missing %s", refID)
		}
		if !strings.Contains(expr, "sum by (exported_namespace)") || !strings.Contains(expr, "max by (exported_namespace, catalog, ref, namespace, table)") {
			t.Fatalf("namespace summary %s does not roll up one series per table: %s", refID, expr)
		}
	}
	if !strings.Contains(summaryByRef["files"], "iceberg_table_data_files") {
		t.Fatal("namespace summary active files are not data files")
	}
	if !strings.Contains(summaryByRef["avg"], "iceberg_table_files_size_bytes") || !strings.Contains(summaryByRef["avg"], "clamp_min") || !strings.Contains(summaryByRef["avg"], "iceberg_table_data_files") {
		t.Fatalf("namespace summary avg = %s", summaryByRef["avg"])
	}
	if !strings.Contains(summaryByRef["snapshots"], "iceberg_table_snapshots") {
		t.Fatalf("namespace summary snapshots = %s", summaryByRef["snapshots"])
	}
	if !strings.Contains(summaryByRef["smallshare"], "iceberg_table_small_files_ratio") || !strings.Contains(summaryByRef["smallshare"], "iceberg_table_data_files") {
		t.Fatalf("namespace summary small-file share = %s", summaryByRef["smallshare"])
	}
	var summaryRename string
	for _, tr := range summary.Transformations {
		if tr.ID == "organize" {
			summaryRename = string(tr.Options)
		}
	}
	for _, column := range []string{"активные файлы", "средний размер", "snapshot", "доля мелких"} {
		if !strings.Contains(summaryRename, column) {
			t.Fatalf("namespace summary rename missing %s", column)
		}
	}

	tableExpr := strings.Join(exprs(table), "\n")
	if strings.Count(tableExpr, "histogram_quantile(") != 2 {
		t.Fatalf("want p50 and p95 only, quantile count = %d", strings.Count(tableExpr, "histogram_quantile("))
	}
	for _, expr := range exprs(table) {
		if strings.Contains(expr, "histogram_quantile(") && !strings.Contains(expr, `table="$table"`) {
			t.Fatalf("quantile is not restricted to the selected table: %s", expr)
		}
		if !strings.Contains(expr, "max by (") && !strings.Contains(expr, "max(") {
			t.Fatalf("table series are not collapsed: %s", expr)
		}
	}
	for _, piece := range []string{
		"iceberg_table_records",
		"iceberg_table_data_files",
		"iceberg_table_files_size_bytes",
		"iceberg_table_snapshot_age_seconds",
		"iceberg_table_partitions",
		"iceberg_table_manifests",
		"iceberg_table_last_snapshot_info",
		"iceberg_table_position_deletes",
		"iceberg_table_equality_deletes",
		"iceberg_table_small_files_ratio",
		"iceberg_table_partition_skew_ratio",
		"iceberg_table_partition_bytes_max",
		"iceberg_table_manifest_cache_age_seconds",
		`le="8388608"`,
		`le="33554432"`,
		`le="134217728"`,
		`le="536870912"`,
		`le="1073741824"`,
		`le="+Inf"`,
	} {
		if !strings.Contains(tableExpr, piece) {
			t.Fatalf("table dashboard missing %s", piece)
		}
	}
	if !strings.Contains(table.panelByTitle(t, "Доля мелких файлов").Description, "кэш") {
		t.Fatal("small-file panel does not say the series is cached")
	}
	if table.panelByTitle(t, "Возраст кэша manifest entries").GridPos.Y <= table.panelByTitle(t, "Доля мелких файлов").GridPos.Y {
		t.Fatal("cache age panel is not next to the file-level panels")
	}

	if namespace.Title != "Iceberg: настройки таблиц" {
		t.Fatalf("namespace title %q", namespace.Title)
	}
	if !variable(t, namespace, "namespace").Multi || !variable(t, namespace, "exported_namespace").Multi {
		t.Fatal("namespace dashboard filters are not multi")
	}
	nsExpr := strings.Join(exprs(namespace), "\n")
	if strings.Contains(nsExpr, "rate(") {
		t.Fatal("namespace dashboard uses rate()")
	}
	for _, piece := range []string{
		"iceberg_table_write_config",
		"iceberg_table_write_target_file_size_bytes",
		"iceberg_table_parquet_row_group_size_bytes",
		"iceberg_table_parquet_page_size_bytes",
		"iceberg_table_manifest_target_size_bytes",
		"iceberg_table_partition_fields",
		"iceberg_table_partition_spec",
		"clamp_min(iceberg_table_data_files",
		"iceberg_table_small_files_ratio",
		"iceberg_table_partition_skew_ratio",
		"iceberg_table_manifest_cache_age_seconds",
		`delete_mode="merge-on-read"`,
		"67108864",
		"1073741824",
		"8388608",
		"536870912",
		"107374182400",
		"> bool 10000",
		`namespace=~"$namespace"`,
	} {
		if !strings.Contains(nsExpr, piece) {
			t.Fatalf("namespace dashboard missing %s", piece)
		}
	}
	list := namespace.panelByTitle(t, "Таблицы")
	if list.Type != "table" {
		t.Fatalf("tables panel type %s", list.Type)
	}
	for _, target := range list.Targets {
		if target.Format != "" {
			t.Fatalf("tables panel query format %q duplicates label columns", target.Format)
		}
	}
	var ids []string
	var filter, join string
	for _, tr := range list.Transformations {
		ids = append(ids, tr.ID)
		switch tr.ID {
		case "filterFieldsByName":
			filter = string(tr.Options)
		case "joinByField":
			join = string(tr.Options)
		}
	}
	if strings.Join(ids, ",") != "timeSeriesTable,filterFieldsByName,joinByField,organize" {
		t.Fatalf("tables panel transformations = %v", ids)
	}
	for _, label := range []string{"catalog", "ref", "exported_namespace", "namespace", "table", "row_id", "delete_mode", "transforms"} {
		if !strings.Contains(filter, label) {
			t.Fatalf("tables panel keeps no %s column", label)
		}
	}
	for _, label := range []string{"pod", "job", "instance", "__name__"} {
		if strings.Contains(filter, label) {
			t.Fatalf("tables panel keeps infra label %s", label)
		}
	}
	if !strings.Contains(join, `"byField"`) || !strings.Contains(join, `row_id`) {
		t.Fatalf("tables panel joins on %s", join)
	}
	keptLabels := 0
	for _, target := range list.Targets {
		if !strings.Contains(target.Expr, `label_join`) || !strings.Contains(target.Expr, `"row_id"`) || !strings.Contains(target.Expr, "max by (row_id") {
			t.Fatalf("tables panel query does not collapse labels: %s", target.RefID)
		}
		if !strings.Contains(target.Expr, `"row_id", "/", "row_id", "exported_namespace"`) {
			t.Fatalf("tables panel row_id drops iceberg namespace: %s", target.RefID)
		}
		if strings.Contains(target.Expr, "max by (row_id, catalog, ref, exported_namespace, namespace, table)") {
			keptLabels++
		}
	}
	if keptLabels != 1 {
		t.Fatalf("want one query to keep table labels, got %d", keptLabels)
	}
	if !namespaceListShowsIcebergNamespace(t, list) {
		t.Fatal("tables panel does not show exported_namespace as the iceberg namespace")
	}
	if !namespaceListLinksBothNamespaces(list) {
		t.Fatal("table link dropped exported_namespace or namespace")
	}
	for _, title := range []string{"Число таблиц", "С замечаниями"} {
		expr := namespace.panelByTitle(t, title).Targets[0].Expr
		if !strings.Contains(expr, "count(max by (exported_namespace, catalog, ref, namespace, table)") {
			t.Fatalf("%s counts replicas: %s", title, expr)
		}
	}

	for _, uid := range []string{
		"iceberg-namespace-overview",
		"iceberg-freshness",
		"iceberg-compaction",
		"iceberg-capacity",
		"iceberg-write-profile",
	} {
		if !dashboardLinks(catalog, uid) || !dashboardLinks(health, uid) {
			t.Fatalf("catalog or health does not link to %s", uid)
		}
	}
	health.eachPanel(func(panel dashPanel) {
		for _, target := range panel.Targets {
			if strings.Contains(target.Expr, "topk(20,") && panel.Type != "barchart" {
				t.Fatalf("panel %q type %s, want barchart", panel.Title, panel.Type)
			}
		}
	})
	if health.panelByTitle(t, "Доля format version").Type != "piechart" || health.panelByTitle(t, "Таблицы по operation").Type != "piechart" {
		t.Fatal("format version or operation is not a piechart")
	}
	if health.panelByTitle(t, "Манифесты по content").Type != "piechart" {
		t.Fatal("manifest content is not a piechart")
	}
	for _, title := range []string{"Таблицы со snapshots > 1000", "Высокие position deletes", "Таблицы с ошибкой scrape", "Мелкие файлы", "Без snapshot"} {
		if health.panelByTitle(t, title).Type != "stat" {
			t.Fatalf("%s is not a stat", title)
		}
	}
	for _, title := range []string{"Snapshots > 1000", "Position deletes > 0.2", "Ошибки scrape"} {
		panel := health.panelByTitle(t, title)
		if panel.Type != "table" {
			t.Fatalf("%s type %s", title, panel.Type)
		}
	}
	if !strings.Contains(health.panelByTitle(t, "Snapshots > 1000").Targets[0].Expr, "> 1000") ||
		!strings.Contains(health.panelByTitle(t, "Position deletes > 0.2").Targets[0].Expr, "> 0.2") ||
		!strings.Contains(health.panelByTitle(t, "Position deletes > 0.2").Targets[0].Expr, "> 1000000") ||
		!strings.Contains(health.panelByTitle(t, "Ошибки scrape").Targets[0].Expr, "== 1") {
		t.Fatal("short fix lists dropped their thresholds")
	}
	if !panelLinks(health.panelByTitle(t, "Мелкие файлы"), "iceberg-compaction") ||
		!panelLinks(health.panelByTitle(t, "Без snapshot"), "iceberg-freshness") {
		t.Fatal("fix counters do not link to the fleet dashboards")
	}

	if catalog.panelByTitle(t, "Каталог up").Type != "stat" || catalog.panelByTitle(t, "Каталог up за окно").Type != "state-timeline" {
		t.Fatal("catalog up is not a stat plus state-timeline")
	}
	for _, title := range []string{"Возраст списка", "Возраст HEAD", "Доля таблиц с ошибкой", "Очередь манифестов"} {
		if catalog.panelByTitle(t, title).Type != "gauge" {
			t.Fatalf("%s is not a gauge", title)
		}
	}
	if catalog.panelByTitle(t, "Очередь manifest entries").Type != "timeseries" {
		t.Fatal("manifest queue history is not a timeseries")
	}
	listAge := catalog.panelByTitle(t, "Возраст списка")
	if !hasThreshold(listAge, 180) {
		t.Fatal("list age gauge lost the 180s threshold")
	}
	if !hasThreshold(catalog.panelByTitle(t, "Доля таблиц с ошибкой"), 0.05) {
		t.Fatal("scrape error gauge lost the 5% threshold")
	}
	queue := catalog.panelByTitle(t, "Очередь манифестов")
	if len(queue.FieldConfig.Defaults.Thresholds.Steps) == 0 || queue.FieldConfig.Defaults.Thresholds.Steps[0].Color != "green" || queue.FieldConfig.Defaults.Thresholds.Steps[0].Value != nil {
		t.Fatal("manifest queue gauge treats zero as a failure")
	}
	if !hasThreshold(queue, 250) {
		t.Fatal("manifest queue gauge has no threshold above the live range")
	}
	scrapeErrors := catalog.panelByTitle(t, "Таблицы с ошибкой scrape")
	if scrapeErrors.Type != "table" || !strings.Contains(scrapeErrors.Targets[0].Expr, "iceberg_table_scrape_error") || !strings.Contains(scrapeErrors.Targets[0].Expr, "== 1") {
		t.Fatalf("scrape error table = %s", scrapeErrors.Targets[0].Expr)
	}

	for _, dash := range []dashboard{health, freshness, overview} {
		dash.eachPanel(func(panel dashPanel) {
			if panel.Type != "table" {
				return
			}
			for _, target := range panel.Targets {
				listsEveryRow := (strings.Contains(target.Expr, "iceberg_table_has_snapshot") && strings.Contains(target.Expr, "== 0")) ||
					strings.Contains(target.Expr, "iceberg_table_snapshot_age_seconds")
				if !listsEveryRow {
					continue
				}
				if !strings.Contains(target.Expr, "count") && !strings.Contains(target.Expr, "topk(") {
					t.Fatalf("%s panel %q lists every table: %s", dash.UID, panel.Title, target.Expr)
				}
			}
		})
	}
	if freshness.panelByTitle(t, "Возраст snapshot").Type != "histogram" {
		t.Fatal("freshness has no histogram")
	}
	if !strings.Contains(freshness.panelByTitle(t, "Самые старые, top 50").Targets[0].Expr, "topk(50,") {
		t.Fatal("oldest tables are not top 50")
	}
	compExpr := strings.Join(exprs(compaction), "\n")
	for _, piece := range []string{
		"iceberg_table_small_files_ratio > 0.5",
		"iceberg_table_data_files > 100",
		"iceberg_table_partition_skew_ratio > 10",
		"iceberg_table_partitions >= 10",
	} {
		if !strings.Contains(compExpr, piece) {
			t.Fatalf("compaction missing %s", piece)
		}
	}
	if compaction.panelByTitle(t, "Кэш старше 2 ч").Type != "gauge" {
		t.Fatal("compaction cache age is not a gauge")
	}
	smallAvg := compaction.panelByTitle(t, "Средний файл ниже 100 МиБ")
	if smallAvg.Type != "table" {
		t.Fatalf("100 MiB table type %s", smallAvg.Type)
	}
	smallAvgExpr := strings.Join(panelExprs(smallAvg), "\n")
	for _, piece := range []string{
		"iceberg_table_files_size_bytes / clamp_min(iceberg_table_data_files, 1) < 104857600",
		"iceberg_table_data_files > 2",
		"iceberg_table_files_size_bytes",
		"label_join",
	} {
		if !strings.Contains(smallAvgExpr, piece) {
			t.Fatalf("100 MiB table missing %s", piece)
		}
	}
	if strings.Contains(smallAvgExpr, "last_compacted") || strings.Contains(smallAvgExpr, "iceberg_table_last_snapshot_info") {
		t.Fatal("100 MiB table includes a compaction timestamp the exporter does not have")
	}
	skewCut := compaction.panelByTitle(t, "Перекос, ratio от 30")
	if skewCut.Type != "table" {
		t.Fatalf("skew cutoff table type %s", skewCut.Type)
	}
	skewCutExpr := strings.Join(panelExprs(skewCut), "\n")
	for _, piece := range []string{
		"iceberg_table_partition_skew_ratio >= 30",
		"iceberg_table_partition_bytes_max >= 31457280",
		"iceberg_table_files_size_bytes",
		"iceberg_table_partitions",
	} {
		if !strings.Contains(skewCutExpr, piece) {
			t.Fatalf("skew cutoff table missing %s", piece)
		}
	}
	alertSkew := compaction.panelByTitle(t, "Таблицы с перекосом")
	if !strings.Contains(strings.Join(panelExprs(alertSkew), "\n"), "iceberg_table_partition_skew_ratio > 10") {
		t.Fatal("alert skew table lost the ratio > 10 filter")
	}
	capExpr := strings.Join(exprs(capacity), "\n")
	if !strings.Contains(capExpr, "[7d]") || strings.Contains(capExpr, "[14d]") || !strings.Contains(capExpr, "iceberg_tables") {
		t.Fatal("capacity anchor is not 7d")
	}
	if capacity.panelByTitle(t, "Байты top 10 namespace").Type != "timeseries" {
		t.Fatal("namespace byte growth is not a timeseries")
	}
	if profile.panelByTitle(t, "Format").Type != "piechart" || profile.panelByTitle(t, "Compression").Type != "piechart" {
		t.Fatal("write profile is missing a piechart")
	}
	profileExpr := strings.Join(exprs(profile), "\n")
	for _, piece := range []string{
		"iceberg_table_write_config",
		"delete_mode",
		"compression",
		"iceberg_table_partition_fields",
		"iceberg_table_write_target_file_size_bytes",
		"iceberg_table_parquet_page_size_bytes",
		"iceberg_table_parquet_row_group_size_bytes",
		"iceberg_table_manifest_target_size_bytes",
		`delete_mode="merge-on-read"`,
	} {
		if !strings.Contains(profileExpr, piece) {
			t.Fatalf("write profile missing %s", piece)
		}
	}
}

func assertAlert(t *testing.T, rules map[string]rule, name, severity, forDur string) {
	t.Helper()
	alert, ok := rules[name]
	if !ok {
		t.Fatalf("missing alert %s", name)
	}
	if alert.Labels["severity"] != severity {
		t.Fatalf("%s severity = %q", name, alert.Labels["severity"])
	}
	if alert.For != forDur {
		t.Fatalf("%s for = %q, want %q", name, alert.For, forDur)
	}
}

func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("go.mod not found")
		}
		dir = parent
	}
}

type ruleFile struct {
	Groups []struct {
		Name  string `yaml:"name"`
		Rules []rule `yaml:"rules"`
	} `yaml:"groups"`
}

type rule struct {
	Record      string            `yaml:"record"`
	Alert       string            `yaml:"alert"`
	Expr        string            `yaml:"expr"`
	For         string            `yaml:"for"`
	Labels      map[string]string `yaml:"labels"`
	Annotations map[string]string `yaml:"annotations"`
}

type dashboard struct {
	UID         string `json:"uid"`
	Title       string `json:"title"`
	Description string `json:"description"`
	Links       []struct {
		URL string `json:"url"`
	} `json:"links"`
	Panels     []dashPanel
	Templating struct {
		List []variableDef `json:"list"`
	} `json:"templating"`
}

type dashPanel struct {
	Title       string `json:"title"`
	Type        string `json:"type"`
	Description string `json:"description"`
	Links       []struct {
		URL string `json:"url"`
	} `json:"links"`
	GridPos struct {
		Y int `json:"y"`
	} `json:"gridPos"`
	FieldConfig struct {
		Defaults struct {
			Links []struct {
				URL string `json:"url"`
			} `json:"links"`
			Thresholds struct {
				Steps []struct {
					Color string   `json:"color"`
					Value *float64 `json:"value"`
				} `json:"steps"`
			} `json:"thresholds"`
		} `json:"defaults"`
		Overrides []struct {
			Matcher struct {
				Options string `json:"options"`
			} `json:"matcher"`
			Properties []struct {
				ID    string          `json:"id"`
				Value json.RawMessage `json:"value"`
			} `json:"properties"`
		} `json:"overrides"`
	} `json:"fieldConfig"`
	Targets []struct {
		Expr         string `json:"expr"`
		Format       string `json:"format"`
		RefID        string `json:"refId"`
		LegendFormat string `json:"legendFormat"`
	} `json:"targets"`
	Transformations []struct {
		ID      string          `json:"id"`
		Options json.RawMessage `json:"options"`
	} `json:"transformations"`
	Panels []dashPanel `json:"panels"`
}

type variableDef struct {
	Name    string `json:"name"`
	Label   string `json:"label"`
	Multi   bool   `json:"multi"`
	Current struct {
		Value any `json:"value"`
	} `json:"current"`
}

func loadDashboard(t *testing.T, path string) dashboard {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var dash dashboard
	if err := json.Unmarshal(raw, &dash); err != nil {
		t.Fatal(err)
	}
	return dash
}

func hasVariable(dash dashboard, name string) bool {
	for _, v := range dash.Templating.List {
		if v.Name == name {
			return true
		}
	}
	return false
}

func dashboardLinks(dash dashboard, uid string) bool {
	for _, link := range dash.Links {
		if strings.Contains(link.URL, "/d/"+uid) {
			return true
		}
	}
	return false
}

func panelLinks(panel dashPanel, uid string) bool {
	for _, link := range panel.Links {
		if strings.Contains(link.URL, "/d/"+uid) {
			return true
		}
	}
	return false
}

func hasThreshold(panel dashPanel, want float64) bool {
	for _, step := range panel.FieldConfig.Defaults.Thresholds.Steps {
		if step.Value != nil && *step.Value == want {
			return true
		}
	}
	return false
}

func variable(t *testing.T, dash dashboard, name string) variableDef {
	t.Helper()
	for _, v := range dash.Templating.List {
		if v.Name == name {
			return v
		}
	}
	t.Fatalf("dashboard %s has no variable %s", dash.UID, name)
	return variableDef{}
}

func exprs(dash dashboard) []string {
	var out []string
	var walk func([]dashPanel)
	walk = func(panels []dashPanel) {
		for _, p := range panels {
			out = append(out, panelExprs(p)...)
			walk(p.Panels)
		}
	}
	walk(dash.Panels)
	return out
}

func panelExprs(panel dashPanel) []string {
	out := make([]string, 0, len(panel.Targets))
	for _, target := range panel.Targets {
		out = append(out, target.Expr)
	}
	return out
}

func (d dashboard) eachPanel(fn func(dashPanel)) {
	var walk func([]dashPanel)
	walk = func(panels []dashPanel) {
		for _, panel := range panels {
			fn(panel)
			walk(panel.Panels)
		}
	}
	walk(d.Panels)
}

func panelLinksTable(panel dashPanel) bool {
	for _, link := range panel.FieldConfig.Defaults.Links {
		if strings.Contains(link.URL, "/d/iceberg-table") &&
			strings.Contains(link.URL, "var-exported_namespace=${__field.labels.exported_namespace}") &&
			strings.Contains(link.URL, "var-catalog=${__field.labels.catalog}") &&
			strings.Contains(link.URL, "var-ref=${__field.labels.ref}") &&
			strings.Contains(link.URL, "var-namespace=${__field.labels.namespace}") &&
			strings.Contains(link.URL, "var-table=${__field.labels.table}") {
			return true
		}
	}
	return false
}

func namespaceListShowsIcebergNamespace(t *testing.T, panel dashPanel) bool {
	t.Helper()
	want := map[string]string{
		"exported_namespace": "namespace Iceberg",
		"namespace":          "namespace Kubernetes",
	}
	for _, override := range panel.FieldConfig.Overrides {
		name, ok := want[override.Matcher.Options]
		if !ok {
			continue
		}
		for _, prop := range override.Properties {
			if prop.ID != "displayName" {
				continue
			}
			var got string
			if err := json.Unmarshal(prop.Value, &got); err != nil {
				t.Fatal(err)
			}
			if got != name {
				return false
			}
			delete(want, override.Matcher.Options)
		}
	}
	return len(want) == 0
}

func namespaceListLinksBothNamespaces(panel dashPanel) bool {
	for _, override := range panel.FieldConfig.Overrides {
		for _, prop := range override.Properties {
			if prop.ID != "links" {
				continue
			}
			var links []struct {
				URL string `json:"url"`
			}
			if err := json.Unmarshal(prop.Value, &links); err != nil {
				return false
			}
			for _, link := range links {
				if strings.Contains(link.URL, "var-exported_namespace=${__data.fields.exported_namespace}") &&
					strings.Contains(link.URL, "var-namespace=${__data.fields.namespace}") &&
					strings.Contains(link.URL, "var-table=${__data.fields.table}") {
					return true
				}
			}
		}
	}
	return false
}

func (d dashboard) panelByTitle(t *testing.T, title string) dashPanel {
	t.Helper()
	var walk func([]dashPanel) (dashPanel, bool)
	walk = func(panels []dashPanel) (dashPanel, bool) {
		for _, p := range panels {
			if p.Title == title {
				return p, true
			}
			if nested, ok := walk(p.Panels); ok {
				return nested, true
			}
		}
		return dashPanel{}, false
	}
	p, ok := walk(d.Panels)
	if !ok {
		t.Fatalf("dashboard %s has no panel %q", d.UID, title)
	}
	return p
}
