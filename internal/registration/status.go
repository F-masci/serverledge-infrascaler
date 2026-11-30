package registration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
)

// FetchNodeStatus performs a GET /status request against a Serverledge node's base API URL
// and decodes its StatusInformation payload. If client is nil, http.DefaultClient is used.
func FetchNodeStatus(ctx context.Context, client *http.Client, apiURL string) (*StatusInformation, error) {
	if client == nil {
		client = http.DefaultClient
	}
	endpoint := strings.TrimRight(apiURL, "/") + "/status"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("unexpected /status code %d", resp.StatusCode)
	}

	var info StatusInformation
	if err := json.NewDecoder(resp.Body).Decode(&info); err != nil {
		return nil, err
	}
	return &info, nil
}
