package httpapi

import "agent-sandbox/internal/orchestrator"

// The limits of a server that sets none.
const (
	MaxUploadFiles           = orchestrator.MaxUploadFiles
	multipartBodyLimit int64 = orchestrator.MaxUploadBytes + 1<<20
)
