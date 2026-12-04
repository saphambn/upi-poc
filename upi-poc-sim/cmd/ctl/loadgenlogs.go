package main

import (
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

var logFetchClient = &http.Client{Timeout: 10 * time.Minute}

// collectAgentLogs copies each agent's run log into destDir and returns the local paths. logFiles[i]
// is the path agents[i] reported in its run summary ("" when it reported none). That path is local to
// the agent's host, so the file is downloaded from the agent's GET /runs/{name}. If the download fails
// but the reported path exists here (agent on this host, or a shared volume), that file is used.
func collectAgentLogs(agents, logFiles []string, destDir string) ([]string, error) {
	var out []string
	for i, remote := range logFiles {
		if remote == "" {
			continue
		}
		local, err := fetchAgentLog(agents[i], remote, destDir)
		if err != nil {
			if _, statErr := os.Stat(remote); statErr == nil {
				out = append(out, remote)
				continue
			}
			return nil, fmt.Errorf("collect loadgen log from %s: %w", agents[i], err)
		}
		out = append(out, local)
	}
	return out, nil
}

func fetchAgentLog(agentURL, remotePath, destDir string) (string, error) {
	name := filepath.Base(remotePath)
	if name == "." || name == "/" || name == ".." {
		return "", fmt.Errorf("invalid log path %q", remotePath)
	}
	if err := os.MkdirAll(destDir, 0o755); err != nil {
		return "", err
	}
	resp, err := logFetchClient.Get(strings.TrimRight(agentURL, "/") + "/runs/" + url.PathEscape(name))
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("GET /runs/%s: HTTP %d", name, resp.StatusCode)
	}
	dest := filepath.Join(destDir, name)
	tmp, err := os.CreateTemp(destDir, name+".part-*")
	if err != nil {
		return "", err
	}
	defer os.Remove(tmp.Name())
	if _, err := io.Copy(tmp, resp.Body); err != nil {
		_ = tmp.Close()
		return "", fmt.Errorf("download %s: %w", name, err)
	}
	if err := tmp.Close(); err != nil {
		return "", err
	}
	if err := os.Rename(tmp.Name(), dest); err != nil {
		return "", err
	}
	return dest, nil
}
