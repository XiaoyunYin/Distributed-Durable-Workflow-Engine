//go:build !linux

package j10promotion

import "os"

func syncReportDirectory(*os.File) error { return nil }
