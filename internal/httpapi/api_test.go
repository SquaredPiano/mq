package httpapi

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"mq/internal/broker"
)

func TestPublishFetchAndExpiredOffset(t *testing.T) {
	queue, err := broker.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := queue.Close(); err != nil {
			t.Error(err)
		}
	})
	handler, err := NewAuthenticatedHandlerWithAdmin(queue, "client-token", "admin-token")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	body := post(t, server.URL+"/v1/publish", "client-token", `{"topic":"events","key":"a2V5","value":"aGVsbG8="}`)
	var published struct {
		OK     bool   `json:"ok"`
		Offset uint64 `json:"offset"`
	}
	if err := json.Unmarshal(body, &published); err != nil || !published.OK || published.Offset != 0 {
		t.Fatalf("publish = %s", body)
	}

	body = post(t, server.URL+"/v1/fetch", "client-token", `{"topic":"events","offset":0,"limit":10}`)
	var fetched struct {
		OK      bool `json:"ok"`
		Records []struct {
			Offset uint64 `json:"offset"`
			Value  []byte `json:"value"`
		} `json:"records"`
	}
	if err := json.Unmarshal(body, &fetched); err != nil || !fetched.OK || len(fetched.Records) != 1 || string(fetched.Records[0].Value) != "hello" {
		t.Fatalf("fetch = %s", body)
	}

	retain := httptest.NewRequest(http.MethodPost, "/v1/topics/retain", bytes.NewBufferString(`{"topic":"events","start_offset":1}`))
	retain.Header.Set("Authorization", "Bearer admin-token")
	retain.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, retain)
	if response.Code != http.StatusOK {
		t.Fatalf("retain status = %d, body %s", response.Code, response.Body.String())
	}

	expired := httptest.NewRequest(http.MethodPost, "/v1/fetch", bytes.NewBufferString(`{"topic":"events","offset":0,"limit":1}`))
	expired.Header.Set("Authorization", "Bearer client-token")
	expired.Header.Set("Content-Type", "application/json")
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, expired)
	if response.Code != http.StatusGone {
		t.Fatalf("expired status = %d, body %s", response.Code, response.Body.String())
	}
}

func post(t *testing.T, url, token, payload string) []byte {
	t.Helper()
	request, err := http.NewRequest(http.MethodPost, url, bytes.NewBufferString(payload))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := readAll(response)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("POST %s status %d: %s", url, response.StatusCode, body)
	}
	return body
}

func readAll(response *http.Response) ([]byte, error) {
	buf := new(bytes.Buffer)
	_, err := buf.ReadFrom(response.Body)
	return buf.Bytes(), err
}

func TestHealthzEndpoint(t *testing.T) {
	queue, err := broker.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = queue.Close()
	})
	handler := NewAuthenticatedHandler(queue, "")
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("healthz status = %d, body %s", rec.Code, rec.Body.String())
	}
	var body struct {
		OK     bool   `json:"ok"`
		Status string `json:"status"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || !body.OK || body.Status != "ok" {
		t.Fatalf("healthz body = %s", rec.Body.String())
	}
}

func TestReadyzEndpoint(t *testing.T) {
	queue, err := broker.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	handler := NewAuthenticatedHandler(queue, "")
	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("readyz status = %d, body %s", rec.Code, rec.Body.String())
	}

	if err := queue.Close(); err != nil {
		t.Fatal(err)
	}
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("readyz after close status = %d, body %s", rec.Code, rec.Body.String())
	}
}

func TestMetricsEndpoint(t *testing.T) {
	queue, err := broker.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = queue.Close()
	})
	if _, err := queue.Publish("events", []byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	handler := NewAuthenticatedHandler(queue, "")
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics status = %d, body %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if !strings.Contains(body, "mq_broker_topics") {
		t.Fatalf("expected mq_broker_topics metric, got: %s", body)
	}
	if !strings.Contains(body, "mq_broker_group_commits_total") {
		t.Fatalf("expected mq_broker_group_commits_total metric, got: %s", body)
	}
	if !strings.Contains(body, "mq_broker_wal_size_bytes") {
		t.Fatalf("expected mq_broker_wal_size_bytes metric, got: %s", body)
	}
	if !strings.Contains(body, "mq_topic_record_count") {
		t.Fatalf("expected mq_topic_record_count metric, got: %s", body)
	}
	if !strings.Contains(body, "mq_broker_closed") {
		t.Fatalf("expected mq_broker_closed metric, got: %s", body)
	}
}

func TestRBACWriterCanPublish(t *testing.T) {
	queue, err := broker.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = queue.Close() })
	tokens := map[string]Role{"writer-token": RoleWriter, "reader-token": RoleReader}
	handler := NewAuthenticatedHandlerWithRoles(queue, tokens)
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	body := post(t, server.URL+"/v1/publish", "writer-token", `{"topic":"events","key":"a2V5","value":"aGVsbG8="}`)
	var published struct {
		OK     bool   `json:"ok"`
		Offset uint64 `json:"offset"`
	}
	if err := json.Unmarshal(body, &published); err != nil || !published.OK || published.Offset != 0 {
		t.Fatalf("publish = %s", body)
	}
}

func TestRBACReaderCannotPublish(t *testing.T) {
	queue, err := broker.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = queue.Close() })
	tokens := map[string]Role{"reader-token": RoleReader}
	handler := NewAuthenticatedHandlerWithRoles(queue, tokens)

	req := httptest.NewRequest(http.MethodPost, "/v1/publish", bytes.NewBufferString(`{"topic":"events","key":"a2V5","value":"aGVsbG8="}`))
	req.Header.Set("Authorization", "Bearer reader-token")
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for reader publishing, got %d", rec.Code)
	}
}

func TestRBACReaderCanFetch(t *testing.T) {
	queue, err := broker.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = queue.Close() })
	if _, err := queue.Publish("events", []byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	tokens := map[string]Role{"reader-token": RoleReader}
	handler := NewAuthenticatedHandlerWithRoles(queue, tokens)
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	body := post(t, server.URL+"/v1/fetch", "reader-token", `{"topic":"events","offset":0,"limit":10}`)
	var fetched struct {
		OK      bool `json:"ok"`
		Records []struct {
			Offset uint64 `json:"offset"`
			Value  []byte `json:"value"`
		} `json:"records"`
	}
	if err := json.Unmarshal(body, &fetched); err != nil || !fetched.OK || len(fetched.Records) != 1 {
		t.Fatalf("fetch = %s", body)
	}
}

func TestRBACNoTokenRejected(t *testing.T) {
	queue, err := broker.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = queue.Close() })
	tokens := map[string]Role{"writer-token": RoleWriter}
	handler := NewAuthenticatedHandlerWithRoles(queue, tokens)

	req := httptest.NewRequest(http.MethodPost, "/v1/publish", bytes.NewBufferString(`{"topic":"events","key":"a2V5","value":"aGVsbG8="}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 with no token, got %d", rec.Code)
	}
}

func TestRBACUnknownTokenRejected(t *testing.T) {
	queue, err := broker.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = queue.Close() })
	tokens := map[string]Role{"writer-token": RoleWriter}
	handler := NewAuthenticatedHandlerWithRoles(queue, tokens)

	req := httptest.NewRequest(http.MethodPost, "/v1/publish", bytes.NewBufferString(`{"topic":"events","key":"a2V5","value":"aGVsbG8="}`))
	req.Header.Set("Authorization", "Bearer wrong-token")
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unknown token, got %d", rec.Code)
	}
}

func TestRBACOperatorCanRetain(t *testing.T) {
	queue, err := broker.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = queue.Close() })
	if _, err := queue.Publish("events", []byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	tokens := map[string]Role{"operator-token": RoleOperator, "reader-token": RoleReader}
	handler := NewAuthenticatedHandlerWithRoles(queue, tokens)

	req := httptest.NewRequest(http.MethodPost, "/v1/topics/retain", bytes.NewBufferString(`{"topic":"events","start_offset":1}`))
	req.Header.Set("Authorization", "Bearer operator-token")
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for operator retain, got %d body=%s", rec.Code, rec.Body.String())
	}
}

func TestRBACReaderCannotRetain(t *testing.T) {
	queue, err := broker.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = queue.Close() })
	tokens := map[string]Role{"reader-token": RoleReader}
	handler := NewAuthenticatedHandlerWithRoles(queue, tokens)

	req := httptest.NewRequest(http.MethodPost, "/v1/topics/retain", bytes.NewBufferString(`{"topic":"events","start_offset":1}`))
	req.Header.Set("Authorization", "Bearer reader-token")
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for reader retain, got %d", rec.Code)
	}
}

func TestRBACHealthzNoAuth(t *testing.T) {
	queue, err := broker.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = queue.Close() })
	tokens := map[string]Role{"writer-token": RoleWriter}
	handler := NewAuthenticatedHandlerWithRoles(queue, tokens)

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for healthz without auth, got %d", rec.Code)
	}
}

func TestRBACAdminCanDoEverything(t *testing.T) {
	queue, err := broker.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = queue.Close() })
	if _, err := queue.Publish("events", []byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	tokens := map[string]Role{"admin-token": RoleAdmin}
	handler := NewAuthenticatedHandlerWithRoles(queue, tokens)
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	body := post(t, server.URL+"/v1/publish", "admin-token", `{"topic":"events","key":"a2V5","value":"aGVsbG8="}`)
	var published struct {
		OK     bool   `json:"ok"`
		Offset uint64 `json:"offset"`
	}
	if err := json.Unmarshal(body, &published); err != nil || !published.OK {
		t.Fatalf("admin publish = %s", body)
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/topics/retain", bytes.NewBufferString(`{"topic":"events","start_offset":1}`))
	req.Header.Set("Authorization", "Bearer admin-token")
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("admin retain = %d body=%s", rec.Code, rec.Body.String())
	}
}

func TestRBACRoleHierarchy(t *testing.T) {
	if RoleReader >= RoleWriter {
		t.Fatal("reader should not allow writer")
	}
	if RoleWriter >= RoleOperator {
		t.Fatal("writer should not allow operator")
	}
	if RoleOperator >= RoleAdmin {
		t.Fatal("operator should not allow admin")
	}
	if !RoleAdmin.Allows(RoleReader) {
		t.Fatal("admin should allow reader")
	}
	if !RoleAdmin.Allows(RoleWriter) {
		t.Fatal("admin should allow writer")
	}
	if !RoleOperator.Allows(RoleReader) {
		t.Fatal("operator should allow reader")
	}
	if !RoleOperator.Allows(RoleWriter) {
		t.Fatal("operator should allow writer")
	}
	if !RoleWriter.Allows(RoleReader) {
		t.Fatal("writer should allow reader")
	}
}
