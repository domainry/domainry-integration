package monitoringmodel

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

func ContentReference(kind, identity string) string {
	digest := sha256.Sum256([]byte(strings.TrimSpace(kind) + "\x00" + strings.TrimSpace(identity)))
	return strings.TrimSpace(kind) + ":" + hex.EncodeToString(digest[:])
}
