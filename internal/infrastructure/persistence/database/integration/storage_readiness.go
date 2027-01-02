package integration

import (
	"encoding/json"
	"time"
)

const storageEvidenceKey = "storage_evidence"

// A bucket HEAD cannot prove permission to read or modify objects. Record
// the configuration used to dispatch each real operation, never credentials
// or a digest derived from their values. This is private invocation metadata.
type storageEvidence struct {
	Target storageTarget `json:"target"`
	Denied bool          `json:"denied"`
}

type storageTarget struct {
	Updated    string `json:"updated"`
	Credential string `json:"revision"`
	Provider   string `json:"provider_revision"`
	Contract   string `json:"contract"`
}

func storageOperation(connector, provider, operation string) bool {
	return connector == "file_storage" && provider == "s3" &&
		(operation == "put_text" || operation == "get_text" || operation == "delete")
}

func (want storageTarget) readiness(op string, call storedInvocation, now time.Time) string {
	age := now.Sub(time.UnixMilli(call.updatedAt))
	if age < 0 || age > 24*time.Hour || want.Updated == "" || want.Credential == "" ||
		want.Provider == "" || want.Contract == "" {
		return "storage_required_" + op
	}
	if call.status == "running" {
		return "storage_pending_" + op
	}
	var metadata struct {
		Evidence storageEvidence `json:"storage_evidence"`
	}
	if json.Unmarshal([]byte(call.metadata), &metadata) != nil || metadata.Evidence.Target != want {
		return "storage_required_" + op
	}
	if metadata.Evidence.Denied {
		return "storage_denied_" + op
	}
	if call.status != "succeeded" {
		return "storage_failed_" + op
	}
	return "ready"
}
