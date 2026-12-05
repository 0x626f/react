package application

import (
	"crypto/rand"
	"fmt"
)

const (
	// GeneratedIdPrefix starts the instance ID Register generates when
	// Configuration.Id is empty.
	GeneratedIdPrefix = "application-id-"
	// GeneratedTagPrefix starts the deployment tag Register generates when
	// Configuration.Tag is empty.
	GeneratedTagPrefix = "application-tag-"
)

// newUUID returns a random (version 4) UUID in its canonical text form.
func newUUID() string {
	var value [16]byte
	_, _ = rand.Read(value[:])
	value[6] = value[6]&0x0f | 0x40
	value[8] = value[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", value[0:4], value[4:6], value[6:8], value[8:10], value[10:])
}
