package agent

import "syscall"

// maxRSSBytes converts ru_maxrss, which Linux reports in KiB, to bytes.
func maxRSSBytes(ru *syscall.Rusage) int64 { return ru.Maxrss * 1024 }
