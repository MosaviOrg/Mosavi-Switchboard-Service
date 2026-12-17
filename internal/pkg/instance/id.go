package instance

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/logmask"
	"github.com/google/uuid"
)

type ecsTaskMeta struct {
	TaskARN string `json:"TaskARN"`
}

// GetID returns a stable identifier for the current ECS task / container.
// Priority: ECS metadata v4 → HOSTNAME env → random UUID. A fallback taken because the task metadata could not be read,
// and the random fallback (the id then changes with every start), are logged once at WARN.
func GetID() string {
	metaURI := os.Getenv("ECS_CONTAINER_METADATA_URI_V4")
	if metaURI != "" {
		taskArn, err := fetchTaskARN(metaURI + "/task")
		if err == nil && taskArn != "" {
			if idx := strings.LastIndex(taskArn, "/"); idx >= 0 && idx+1 < len(taskArn) {
				return taskArn[idx+1:]
			}
			return taskArn
		}
		reason := "empty task ARN"
		if err != nil {
			reason = logmask.Error(err)
		}
		log.Warnf("instance: task metadata not available, falling back to HOSTNAME or a random id: %s", reason)
	}

	if hn := strings.TrimSpace(os.Getenv("HOSTNAME")); hn != "" {
		return hn
	}

	id := uuid.NewString()
	log.Warnf("instance: no task metadata and no HOSTNAME, using a random instance id=%s (it changes with every start)", id)
	return id
}

func fetchTaskARN(url string) (string, error) {
	transport := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   800 * time.Millisecond,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		TLSHandshakeTimeout:   800 * time.Millisecond,
		ResponseHeaderTimeout: 800 * time.Millisecond,
		IdleConnTimeout:       30 * time.Second,
		MaxIdleConns:          10,
		MaxIdleConnsPerHost:   10,
		DisableCompression:    true,
	}

	client := &http.Client{
		Timeout:   1200 * time.Millisecond,
		Transport: transport,
	}

	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, url, nil)
	if err != nil {
		return "", err
	}

	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer func() {
		if cerr := resp.Body.Close(); cerr != nil {
			log.Debugf("instance: fetch task arn close body: %s", logmask.Error(cerr))
		}
	}()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("fetch task arn failed with status code: %d", resp.StatusCode)
	}

	var meta ecsTaskMeta
	if err := json.NewDecoder(resp.Body).Decode(&meta); err != nil {
		return "", err
	}
	return strings.TrimSpace(meta.TaskARN), nil
}
