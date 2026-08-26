package replication

import "strings"

// hdfsPathOf strips any scheme and authority, leaving the cluster-local path:
// "hdfs://nn:8020/warehouse/x" and "hdfs://nameservice1/warehouse/x" both
// become "/warehouse/x".
//
// Paths reach the daemon in both forms. Inotify reports cluster-local paths,
// but the metastore stores fully qualified ones, and a handoff or a
// hand-written operation can carry either. Neither the filter nor the target
// path should depend on which: an authority says where a file is, not whether
// it is in scope or where its copy belongs.
//
// Getting this wrong is quiet rather than loud. path.Join collapses the double
// slash, so joining a qualified path onto a target root yields
// "/mirror/hdfs:/nn:8020/warehouse/x" — the cluster name buried inside the DR
// namespace — and a glob written as "/warehouse/**" simply never matches, so
// the file is skipped without a word.
func hdfsPathOf(sourcePath string) string {
	if idx := strings.Index(sourcePath, "://"); idx >= 0 {
		if slash := strings.Index(sourcePath[idx+3:], "/"); slash >= 0 {
			return sourcePath[idx+3+slash:]
		}
	}
	return sourcePath
}
