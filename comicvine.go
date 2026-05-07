package comicvine

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sync/singleflight"
)

const (
	DefaultSearchCacheTTL = 24 * time.Hour
	DefaultIssueCacheTTL  = 7 * 24 * time.Hour
)

// Field is a ComicVine API field name passed to field_list.
type Field string

const (
	FieldID            Field = "id"
	FieldName          Field = "name"
	FieldDeck          Field = "deck"
	FieldDescription   Field = "description"
	FieldImage         Field = "image"
	FieldSiteDetailURL Field = "site_detail_url"

	// Volume-specific fields.
	FieldStartYear     Field = "start_year"
	FieldPublisher     Field = "publisher"
	FieldCountOfIssues Field = "count_of_issues"

	// Issue-specific fields.
	FieldIssueNumber   Field = "issue_number"
	FieldVolume        Field = "volume"
	FieldCoverDate     Field = "cover_date"
	FieldStoreDate     Field = "store_date"
	FieldPersonCredits Field = "person_credits"
)

// Volume represents a ComicVine volume (series).
type Volume struct {
	ID            int       `json:"id,omitempty"`
	Name          string    `json:"name,omitempty"`
	StartYear     string    `json:"start_year,omitempty"`
	Deck          string    `json:"deck,omitempty"`
	Publisher     string    `json:"publisher,omitempty"`
	Description   string    `json:"description,omitempty"`
	CountOfIssues int       `json:"count_of_issues,omitempty"`
	Image         *ImageRef `json:"image,omitempty"`
	SiteDetailURL string    `json:"site_detail_url,omitempty"`
}

// Issue represents a ComicVine issue.
type Issue struct {
	ID             int            `json:"id,omitempty"`
	VolumeID       int            `json:"volume_id,omitempty"`
	Name           string         `json:"name,omitempty"`
	IssueNumber    string         `json:"issue_number,omitempty"`
	Deck           string         `json:"deck,omitempty"`
	Description    string         `json:"description,omitempty"`
	CoverDate      string         `json:"cover_date,omitempty"`
	StoreDate      string         `json:"store_date,omitempty"`
	Image          *ImageRef      `json:"image,omitempty"`
	SiteDetailURL  string         `json:"site_detail_url,omitempty"`
	PersonCredits  []PersonCredit `json:"person_credits,omitempty"`
}

// ImageRef is the image object returned by the ComicVine API.
// Fields are ordered from smallest to largest for easy size selection.
type ImageRef struct {
	IconURL        string `json:"icon_url,omitempty"`
	TinyURL        string `json:"tiny_url,omitempty"`
	ThumbURL       string `json:"thumb_url,omitempty"`
	SmallURL       string `json:"small_url,omitempty"`
	MediumURL      string `json:"medium_url,omitempty"`
	ScreenURL      string `json:"screen_url,omitempty"`
	ScreenLargeURL string `json:"screen_large_url,omitempty"`
	SuperURL       string `json:"super_url,omitempty"`
	OriginalURL    string `json:"original_url,omitempty"`
}

// PublisherRef is the publisher object embedded in a search result.
type PublisherRef struct {
	Name string `json:"name,omitempty"`
}

// PersonCredit represents a single creator credit on a ComicVine issue.
type PersonCredit struct {
	Name string `json:"name,omitempty"`
	Role string `json:"role,omitempty"`
}

// VolumeResult is a single volume entry in a search response.
type VolumeResult struct {
	ID            int           `json:"id,omitempty"`
	Name          string        `json:"name,omitempty"`
	StartYear     string        `json:"start_year,omitempty"`
	Deck          string        `json:"deck,omitempty"`
	Description   string        `json:"description,omitempty"`
	Publisher     *PublisherRef `json:"publisher,omitempty"`
	CountOfIssues int           `json:"count_of_issues,omitempty"`
	Image         *ImageRef     `json:"image,omitempty"`
	SiteDetailURL string        `json:"site_detail_url,omitempty"`
}

// SearchResponse is the top-level JSON response from the ComicVine search endpoint.
type SearchResponse struct {
	Error   string         `json:"error"`
	Results []VolumeResult `json:"results"`
}

// VolumeRef is the volume object embedded in an issue result.
type VolumeRef struct {
	ID int `json:"id,omitempty"`
}

// IssueResult is a single issue entry in an issues response.
type IssueResult struct {
	ID            int            `json:"id,omitempty"`
	Name          string         `json:"name,omitempty"`
	IssueNumber   string         `json:"issue_number,omitempty"`
	Deck          string         `json:"deck,omitempty"`
	Description   string         `json:"description,omitempty"`
	CoverDate     string         `json:"cover_date,omitempty"`
	StoreDate     string         `json:"store_date,omitempty"`
	Image         *ImageRef      `json:"image,omitempty"`
	SiteDetailURL string         `json:"site_detail_url,omitempty"`
	Volume        *VolumeRef     `json:"volume,omitempty"`
	PersonCredits []PersonCredit `json:"person_credits,omitempty"`
}

// IssuesResponse is the top-level JSON response from the ComicVine issues endpoint.
type IssuesResponse struct {
	Error   string        `json:"error"`
	Results []IssueResult `json:"results"`
}

// VolumeSearcher executes a ComicVine volume search.
type VolumeSearcher interface {
	// Fields restricts which fields ComicVine returns. Omit to receive all fields.
	Fields(fields ...Field) VolumeSearcher
	// Do sends the request and returns matching volumes.
	Do(ctx context.Context) ([]Volume, error)
}

// IssueSearcher executes a ComicVine issue list request.
type IssueSearcher interface {
	// Fields restricts which fields ComicVine returns. Omit to receive all fields.
	Fields(fields ...Field) IssueSearcher
	// Do sends the request and returns issues for the volume.
	Do(ctx context.Context) ([]Issue, error)
}

// Client is a rate-limited ComicVine API client.
type Client struct {
	baseURL    string
	apiKey     string
	httpClient *http.Client
	rl         *rateLimiter
	sf         singleflight.Group
}

// NewClient creates a Client that allows at most 200 requests per hour
// (one request every 18 seconds).
func NewClient(baseURL, apiKey string) *Client {
	return NewClientWithInterval(baseURL, apiKey, 18*time.Second)
}

// NewClientWithInterval creates a Client with a custom rate-limit interval.
// Useful for tests where the default 18-second interval is too slow.
func NewClientWithInterval(baseURL, apiKey string, interval time.Duration) *Client {
	return &Client{
		baseURL:    baseURL,
		apiKey:     apiKey,
		httpClient: &http.Client{Timeout: 30 * time.Second},
		rl:         newRateLimiter(interval),
	}
}

// SearchVolumes returns a VolumeSearcher builder for the given query.
// Concurrent Do calls with the same query and field set are deduplicated via
// singleflight.
func (c *Client) SearchVolumes(query string) VolumeSearcher {
	return &volumeSearch{client: c, query: query}
}

// GetIssues returns an IssueSearcher builder for the given volume ID.
// Concurrent Do calls with the same volumeID and field set are deduplicated via
// singleflight.
func (c *Client) GetIssues(volumeID int) IssueSearcher {
	return &issueSearch{client: c, volumeID: volumeID}
}

// volumeSearch implements VolumeSearcher.
type volumeSearch struct {
	client *Client
	query  string
	fields []Field
}

func (s *volumeSearch) Fields(fields ...Field) VolumeSearcher {
	s.fields = fields
	return s
}

func (s *volumeSearch) Do(ctx context.Context) ([]Volume, error) {
	key := "search:" + s.query + ":" + fieldKey(s.fields)
	res, err, _ := s.client.sf.Do(key, func() (any, error) {
		return s.client.searchVolumes(ctx, s.query, s.fields)
	})
	if err != nil {
		return nil, err
	}
	return res.([]Volume), nil
}

// issueSearch implements IssueSearcher.
type issueSearch struct {
	client   *Client
	volumeID int
	fields   []Field
}

func (s *issueSearch) Fields(fields ...Field) IssueSearcher {
	s.fields = fields
	return s
}

func (s *issueSearch) Do(ctx context.Context) ([]Issue, error) {
	key := "issues:" + strconv.Itoa(s.volumeID) + ":" + fieldKey(s.fields)
	res, err, _ := s.client.sf.Do(key, func() (any, error) {
		return s.client.getIssues(ctx, s.volumeID, s.fields)
	})
	if err != nil {
		return nil, err
	}
	return res.([]Issue), nil
}

func (c *Client) searchVolumes(ctx context.Context, query string, fields []Field) ([]Volume, error) {
	if err := c.rl.acquire(ctx); err != nil {
		return nil, err
	}

	u, err := url.Parse(c.baseURL + "/search/")
	if err != nil {
		return nil, fmt.Errorf("parse url: %w", err)
	}
	q := u.Query()
	q.Set("api_key", c.apiKey)
	q.Set("format", "json")
	q.Set("query", query)
	q.Set("resources", "volume")
	if fl := fieldListParam(fields); fl != "" {
		q.Set("field_list", fl)
	}
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("new request: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("do request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("unexpected status: %d", resp.StatusCode)
	}

	var result SearchResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("decode response: %w", err)
	}
	if result.Error != "OK" {
		return nil, fmt.Errorf("api error: %s", result.Error)
	}

	volumes := make([]Volume, len(result.Results))
	for i, r := range result.Results {
		volumes[i] = Volume{
			ID:            r.ID,
			Name:          r.Name,
			StartYear:     r.StartYear,
			Deck:          r.Deck,
			Description:   r.Description,
			CountOfIssues: r.CountOfIssues,
			Image:         r.Image,
			SiteDetailURL: r.SiteDetailURL,
		}
		if r.Publisher != nil {
			volumes[i].Publisher = r.Publisher.Name
		}
	}
	return volumes, nil
}

func (c *Client) getIssues(ctx context.Context, volumeID int, fields []Field) ([]Issue, error) {
	if err := c.rl.acquire(ctx); err != nil {
		return nil, err
	}

	u, err := url.Parse(c.baseURL + "/issues/")
	if err != nil {
		return nil, fmt.Errorf("parse url: %w", err)
	}
	q := u.Query()
	q.Set("api_key", c.apiKey)
	q.Set("format", "json")
	q.Set("filter", fmt.Sprintf("volume:%d", volumeID))
	if fl := fieldListParam(fields); fl != "" {
		q.Set("field_list", fl)
	}
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("new request: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("do request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("unexpected status: %d", resp.StatusCode)
	}

	var result IssuesResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("decode response: %w", err)
	}
	if result.Error != "OK" {
		return nil, fmt.Errorf("api error: %s", result.Error)
	}

	issues := make([]Issue, len(result.Results))
	for i, r := range result.Results {
		issues[i] = Issue{
			ID:            r.ID,
			Name:          r.Name,
			IssueNumber:   r.IssueNumber,
			Deck:          r.Deck,
			Description:   r.Description,
			CoverDate:     r.CoverDate,
			StoreDate:     r.StoreDate,
			Image:         r.Image,
			SiteDetailURL: r.SiteDetailURL,
			PersonCredits: r.PersonCredits,
		}
		if r.Volume != nil {
			issues[i].VolumeID = r.Volume.ID
		}
	}
	return issues, nil
}

// fieldKey returns a normalised string representation of fields suitable for
// use as part of a singleflight or cache key.
func fieldKey(fields []Field) string {
	if len(fields) == 0 {
		return ""
	}
	sorted := make([]string, len(fields))
	for i, f := range fields {
		sorted[i] = string(f)
	}
	slices.Sort(sorted)
	return strings.Join(sorted, ",")
}

// fieldListParam returns the sorted, comma-joined field_list query parameter
// value, or an empty string when no fields are specified.
func fieldListParam(fields []Field) string {
	return fieldKey(fields)
}

// rateLimiter implements a token-bucket rate limiter with a bucket size of 1.
// A background goroutine refills the bucket at the given interval.
// All operations go through a buffered channel, making it goroutine-safe.
type rateLimiter struct {
	tokens chan struct{}
}

func newRateLimiter(interval time.Duration) *rateLimiter {
	r := &rateLimiter{tokens: make(chan struct{}, 1)}
	r.tokens <- struct{}{} // grant initial token so first request is immediate
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for range ticker.C {
			select {
			case r.tokens <- struct{}{}:
			default:
			}
		}
	}()
	return r
}

func (r *rateLimiter) acquire(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-r.tokens:
		return nil
	}
}
