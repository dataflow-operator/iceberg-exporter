package metadata

import (
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
)

const (
	propRecords         = "total-records"
	propDataFiles       = "total-data-files"
	propFileSize        = "total-files-size"
	propDeleteFiles     = "total-delete-files"
	propPositionDeletes = "total-position-deletes"
	propEqualityDeletes = "total-equality-deletes"
	propAddedDataFiles  = "added-data-files"
	propAddedRecords    = "added-records"
	propAddedFileSize   = "added-files-size"
)

// Stats is the current metadata snapshot, without manifest entries.
// SnapshotTime and LastUpdated are absolute instants. Age is computed when
// the gauges are published, so a cached summary stays fresh across scrapes.
type Stats struct {
	FormatVersion      int
	HasSnapshot        bool
	SnapshotID         int64
	SnapshotTime       time.Time
	LastUpdated        time.Time
	Snapshots          int
	MetadataLogEntries int
	SnapshotLogEntries int
	Records            int64
	DataFiles          int64
	FileSizeBytes      int64
	DeleteFiles        int64
	PositionDeletes    int64
	EqualityDeletes    int64
	AddedDataFiles     int64
	AddedRecords       int64
	AddedFileSizeBytes int64
	// Operation is empty when the table has no current snapshot.
	// It is one of append, overwrite, delete, replace.
	Operation string
	// DataManifests, DeleteManifests, and PartitionSpecs come from the
	// current snapshot manifest list. They stay zero until that list is read.
	// PartitionSpecs is the number of distinct partition spec ids in the list.
	DataManifests   int
	DeleteManifests int
	PartitionSpecs  int

	// Write settings come from table properties, not from the snapshot summary.
	// Enum fields are unset when the key is absent and other when the value is
	// outside the known set. Numeric fields are published only when Set is true:
	// the property was an integer greater than zero. A missing key is not filled
	// with the Iceberg spec default.
	Format              string
	DeleteMode          string
	UpdateMode          string
	MergeMode           string
	DistributionMode    string
	Compression         string
	TargetFileSize      int64
	TargetFileSizeSet   bool
	RowGroupSize        int64
	RowGroupSizeSet     bool
	PageSize            int64
	PageSizeSet         bool
	ManifestTarget      int64
	ManifestTargetSet   bool
	PartitionFields     int
	PartitionSpecID     int
	PartitionTransforms string

	// Retention comes from snapshots, the snapshot log, and refs already
	// loaded with the metadata JSON. No extra warehouse read is involved.
	// FirstSnapshot is the earliest retained snapshot, not table creation:
	// expire trims the log. It is taken from the snapshot log, and from
	// snapshots only when that log is empty.
	FirstSnapshot    time.Time
	FirstSnapshotSet bool
	// Branches counts metadata refs of type branch. A table with only main
	// is 1. Tags are not included, and these are not catalog refs.
	Branches int
	// LastReplace is the latest retained snapshot whose operation is replace.
	// rewrite_data_files writes replace. Compaction stored as overwrite is
	// not included. The series is absent when no such snapshot remains.
	LastReplace    time.Time
	LastReplaceSet bool
	// Inactive data files and bytes estimate bytes still referenced by older
	// snapshots: the sum of added-data-files and added-files-size over retained
	// snapshots, minus the current totals. A file is counted in added-* once,
	// in the snapshot that added it. The result is clamped at zero and is low
	// when an older snapshot has no summary. InactiveSizeRatio is the inactive
	// byte estimate divided by the sum of added-files-size, or zero when that
	// sum is not positive.
	InactiveDataFiles int64
	InactiveFileBytes int64
	InactiveSizeRatio float64
}

type parsed struct {
	Stats     Stats
	ContentID string
	// manifestList is the current snapshot manifest list location.
	// It is empty when the snapshot has no list file.
	manifestList string
	// embeddedPresent is true when the snapshot uses the v1 manifests array,
	// including an explicitly empty array. Those paths have no spec ids.
	embeddedPresent   bool
	embeddedManifests int
	embeddedPaths     []string
	metadataSpecs     int
}

// Parse reads metadata JSON with iceberg-go and keeps the current snapshot
// summary. A table with no current snapshot is valid: every total is zero
// and HasSnapshot is false.
func Parse(raw []byte) (parsed, error) {
	meta, err := table.ParseMetadataBytes(raw)
	if err != nil {
		return parsed{}, fmt.Errorf("metadata: parse: %w", err)
	}
	stats, err := statsFrom(meta)
	if err != nil {
		return parsed{}, err
	}
	id := ""
	if u := meta.TableUUID(); u != uuid.Nil {
		id = u.String()
	}
	out := parsed{
		Stats:         stats,
		ContentID:     id,
		metadataSpecs: len(meta.PartitionSpecs()),
	}
	if snap := meta.CurrentSnapshot(); snap != nil {
		out.manifestList = snap.ManifestList
		out.embeddedPresent = snap.ManifestLocations != nil
		out.embeddedManifests = len(snap.ManifestLocations)
		out.embeddedPaths = slices.Clone(snap.ManifestLocations)
	}
	return out, nil
}

func statsFrom(meta table.Metadata) (Stats, error) {
	stats := Stats{
		FormatVersion:      meta.Version(),
		LastUpdated:        millis(meta.LastUpdatedMillis()),
		Snapshots:          len(meta.Snapshots()),
		MetadataLogEntries: len(slices.Collect(meta.PreviousFiles())),
		SnapshotLogEntries: len(slices.Collect(meta.SnapshotLogs())),
	}
	applyWriteConfig(&stats, meta)
	applyRetentionTimes(&stats, meta)
	if snap := meta.CurrentSnapshot(); snap != nil {
		if err := applyCurrentSnapshot(&stats, snap); err != nil {
			return Stats{}, err
		}
	}
	if err := applyInactive(&stats, meta); err != nil {
		return Stats{}, err
	}
	return stats, nil
}

func applyCurrentSnapshot(stats *Stats, snap *table.Snapshot) error {
	if snap.Summary == nil {
		return fmt.Errorf("metadata: snapshot %d has no summary", snap.SnapshotID)
	}
	op, err := table.ValidOperation(string(snap.Summary.Operation))
	if err != nil {
		return fmt.Errorf("metadata: snapshot %d: %w", snap.SnapshotID, err)
	}
	props := snap.Summary.Properties
	records, err := summaryInt(props, propRecords)
	if err != nil {
		return err
	}
	dataFiles, err := summaryInt(props, propDataFiles)
	if err != nil {
		return err
	}
	fileSize, err := summaryInt(props, propFileSize)
	if err != nil {
		return err
	}
	deleteFiles, err := summaryInt(props, propDeleteFiles)
	if err != nil {
		return err
	}
	positionDeletes, err := summaryInt(props, propPositionDeletes)
	if err != nil {
		return err
	}
	equalityDeletes, err := summaryInt(props, propEqualityDeletes)
	if err != nil {
		return err
	}
	addedFiles, err := summaryInt(props, propAddedDataFiles)
	if err != nil {
		return err
	}
	addedRecords, err := summaryInt(props, propAddedRecords)
	if err != nil {
		return err
	}
	addedSize, err := summaryInt(props, propAddedFileSize)
	if err != nil {
		return err
	}
	stats.HasSnapshot = true
	stats.SnapshotID = snap.SnapshotID
	stats.SnapshotTime = millis(snap.TimestampMs)
	stats.Records = records
	stats.DataFiles = dataFiles
	stats.FileSizeBytes = fileSize
	stats.DeleteFiles = deleteFiles
	stats.PositionDeletes = positionDeletes
	stats.EqualityDeletes = equalityDeletes
	stats.AddedDataFiles = addedFiles
	stats.AddedRecords = addedRecords
	stats.AddedFileSizeBytes = addedSize
	stats.Operation = string(op)
	return nil
}

func applyRetentionTimes(stats *Stats, meta table.Metadata) {
	stats.Branches = branchCount(meta)
	if ms, ok := earliestSnapshotMillis(meta); ok {
		stats.FirstSnapshot = millis(ms)
		stats.FirstSnapshotSet = true
	}
	if ms, ok := latestReplaceMillis(meta); ok {
		stats.LastReplace = millis(ms)
		stats.LastReplaceSet = true
	}
}

func branchCount(meta table.Metadata) int {
	n := 0
	for _, ref := range meta.Refs() {
		if ref.SnapshotRefType == table.BranchRef {
			n++
		}
	}
	return n
}

// earliestSnapshotMillis prefers the snapshot log. Snapshots are the fallback
// only when the log is empty, so a log entry is not compared with snapshot
// timestamps that expire may already have dropped from the other list.
func earliestSnapshotMillis(meta table.Metadata) (int64, bool) {
	var (
		minMS int64
		found bool
	)
	for entry := range meta.SnapshotLogs() {
		if !found || entry.TimestampMs < minMS {
			minMS = entry.TimestampMs
			found = true
		}
	}
	if found {
		return minMS, true
	}
	snaps := meta.Snapshots()
	if len(snaps) == 0 {
		return 0, false
	}
	minMS = snaps[0].TimestampMs
	for i := 1; i < len(snaps); i++ {
		if snaps[i].TimestampMs < minMS {
			minMS = snaps[i].TimestampMs
		}
	}
	return minMS, true
}

func latestReplaceMillis(meta table.Metadata) (int64, bool) {
	var (
		maxMS int64
		found bool
	)
	for _, snap := range meta.Snapshots() {
		if snap.Summary == nil || snap.Summary.Operation != table.OpReplace {
			continue
		}
		if !found || snap.TimestampMs > maxMS {
			maxMS = snap.TimestampMs
			found = true
		}
	}
	return maxMS, found
}

func applyInactive(stats *Stats, meta table.Metadata) error {
	var addedFiles, addedBytes int64
	for _, snap := range meta.Snapshots() {
		if snap.Summary == nil {
			continue
		}
		files, err := summaryInt(snap.Summary.Properties, propAddedDataFiles)
		if err != nil {
			return fmt.Errorf("metadata: snapshot %d: %w", snap.SnapshotID, err)
		}
		size, err := summaryInt(snap.Summary.Properties, propAddedFileSize)
		if err != nil {
			return fmt.Errorf("metadata: snapshot %d: %w", snap.SnapshotID, err)
		}
		addedFiles += files
		addedBytes += size
	}
	stats.InactiveDataFiles = nonNegative(addedFiles - stats.DataFiles)
	stats.InactiveFileBytes = nonNegative(addedBytes - stats.FileSizeBytes)
	stats.InactiveSizeRatio = inactiveRatio(stats.InactiveFileBytes, addedBytes)
	return nil
}

func nonNegative(n int64) int64 {
	if n < 0 {
		return 0
	}
	return n
}

func inactiveRatio(inactive, added int64) float64 {
	if inactive <= 0 || added <= 0 {
		return 0
	}
	return float64(inactive) / float64(added)
}

func summaryInt(props iceberg.Properties, key string) (int64, error) {
	raw, ok := props[key]
	if !ok || raw == "" {
		return 0, nil
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("metadata: snapshot summary %s: %w", key, err)
	}
	return n, nil
}

func millis(ms int64) time.Time {
	if ms == 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms).UTC()
}
