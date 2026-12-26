/*
 * Copyright (c) 2024 Sergey Alexeev
 * Email: sergeyalexeev@yahoo.com
 *
 *  Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT) file for details.
 */

package nethttp

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/gorundebug/servicelib/tests/mockservice"
)

var testEnv *mockservice.TestEnv

func TestMain(m *testing.M) {
	mockservice.Main("..", func(env *mockservice.TestEnv) int {
		testEnv = env
		return m.Run()
	})
}

func sendRequest() error {
	url := "http://127.0.0.1:9091/data"
	data := []byte(`{"text":"OK"}`)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewBuffer(data))
	if err != nil {
		return fmt.Errorf("error creating request: %s", err)
	}
	req.Header.Set("Content-Type", "application/json")

	client := &http.Client{}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("error sending request: %s", err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	_, err = io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("error reading response: %s", err)
	}

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("status code is %d", resp.StatusCode)
	}

	return nil
}

func TestNetHTTPEndpointConsumer(t *testing.T) {
	service := testEnv.Service
	assert.Equal(t, nil, sendRequest())
	select {
	case <-service.RequestDataCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for request data")
	}
	rd := service.RequestData.Load()
	assert.NotNilf(t, rd, "request data is nil")
	if rd != nil {
		assert.Equal(t, "OK", rd.Text)
	}
}

func TestNetHTTPEndpointRejectsOtherMethod(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:9091/data", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	assert.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode)
	assert.Equal(t, http.MethodPost, resp.Header.Get("Allow"))
}
