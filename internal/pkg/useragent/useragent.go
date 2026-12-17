// Package useragent parses the Mosavi client User-Agent tokens (Version/, Environment/).
// The version is only logged; it never changes how a client is treated.
package useragent

import (
	"strings"
)

// ExtractVersionFromUA extracts the version number from the User-Agent (for logs only).
// UA format: Version/1.8.2 Build/944 OS/ios OSVersion/26.3.1 Device/iPhone13,2
func ExtractVersionFromUA(ua string) string {
	for _, part := range strings.Split(ua, " ") {
		if strings.HasPrefix(part, "Version/") {
			return part[len("Version/"):]
		}
	}
	return ""
}

// ExtractEnvironmentFromUA extracts the Environment field from the User-Agent
// UA format: ... Environment/pre
func ExtractEnvironmentFromUA(ua string) string {
	for _, part := range strings.Split(ua, " ") {
		if strings.HasPrefix(part, "Environment/") {
			return part[len("Environment/"):]
		}
	}
	return ""
}
