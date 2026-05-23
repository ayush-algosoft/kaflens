package obs

import "os"

func stdoutWrite(p []byte) (int, error) { return os.Stdout.Write(p) }
