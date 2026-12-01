package j10promotion

import "os"

func syncReportDirectory(dir *os.File) error { return dir.Sync() }
