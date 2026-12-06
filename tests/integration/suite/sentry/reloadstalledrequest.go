/*
Copyright 2026 The Dapr Authors
Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at
    http://www.apache.org/licenses/LICENSE-2.0
Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package sentry

import (
	"context"
<<<<<<< HEAD
=======
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
>>>>>>> upstream/release-1.18
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
<<<<<<< HEAD
=======
	"time"
>>>>>>> upstream/release-1.18

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

<<<<<<< HEAD
=======
	sentryv1pb "github.com/dapr/dapr/pkg/proto/sentry/v1"
>>>>>>> upstream/release-1.18
	"github.com/dapr/dapr/tests/integration/framework"
	procsentry "github.com/dapr/dapr/tests/integration/framework/process/sentry"
	"github.com/dapr/dapr/tests/integration/suite"
)

func init() {
	suite.Register(new(reloadStalledRequest))
}

// reloadStalledRequest tests that a client holding a request open on the
// healthz port cannot make Sentry exit when it reloads its credentials.
type reloadStalledRequest struct {
	sentry *procsentry.Sentry
}

func (r *reloadStalledRequest) Setup(t *testing.T) []framework.Option {
	r.sentry = procsentry.New(t, procsentry.WithTrustDomain("integration.test.dapr.io"))
	return []framework.Option{
		framework.WithProcesses(r.sentry),
	}
}

func (r *reloadStalledRequest) Run(t *testing.T, ctx context.Context) {
	r.sentry.WaitUntilRunning(t, ctx)

<<<<<<< HEAD
	const sentryID = "spiffe://integration.test.dapr.io/ns/default/dapr-sentry"
	r.sentry.SignSVID(t, ctx, sentryID, "default", "my-app")
=======
	r.sign(t, ctx)
>>>>>>> upstream/release-1.18

	// The request declares a body byte that is never sent, so it stays in
	// flight for as long as the connection is open.
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", "localhost:"+strconv.Itoa(r.sentry.HealthzPort()))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	_, err = conn.Write([]byte("GET /healthz HTTP/1.1\r\nHost: localhost\r\nContent-Length: 1\r\n\r\n"))
	require.NoError(t, err)

	// Sentry reloads 2 seconds after a file in its credentials directory
<<<<<<< HEAD
	// changes.
=======
	// changes, and gives its HTTP servers 5 seconds to shut down.
>>>>>>> upstream/release-1.18
	require.NoError(t, os.WriteFile(
		filepath.Join(r.sentry.CredentialsDir(), "ca.crt"),
		r.sentry.CABundle().X509.TrustAnchors, 0o600,
	))

	// The stalled request gets no response: the read returns when the
	// connection is closed, which is when the old healthz server is gone.
<<<<<<< HEAD
	defer context.AfterFunc(ctx, func() { conn.Close() })()
	n, err := conn.Read(make([]byte, 1))
	require.Error(t, err)
	require.NoError(t, ctx.Err(), "the reload should have closed the stalled connection")
	assert.Zero(t, n)

	r.sentry.WaitUntilRunning(t, ctx)
	r.sentry.SignSVID(t, ctx, sentryID, "default", "my-app")
=======
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Second*20)))
	n, err := conn.Read(make([]byte, 1))
	require.Error(t, err)
	require.NotErrorIs(t, err, os.ErrDeadlineExceeded, "the reload should have closed the stalled connection")
	assert.Zero(t, n)

	r.sentry.WaitUntilRunning(t, ctx)
	r.sign(t, ctx)
}

func (r *reloadStalledRequest) sign(t *testing.T, ctx context.Context) {
	t.Helper()

	_, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	csr, err := x509.CreateCertificateRequest(rand.Reader, new(x509.CertificateRequest), key)
	require.NoError(t, err)

	conn := r.sentry.DialGRPC(t, ctx, "spiffe://integration.test.dapr.io/ns/default/dapr-sentry")
	resp, err := sentryv1pb.NewCAClient(conn).SignCertificate(ctx, &sentryv1pb.SignCertificateRequest{
		Id:                        "my-app",
		Namespace:                 "default",
		CertificateSigningRequest: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: csr}),
		TokenValidator:            sentryv1pb.SignCertificateRequest_INSECURE,
	})
	require.NoError(t, err)
	require.NotEmpty(t, resp.GetWorkloadCertificate())
>>>>>>> upstream/release-1.18
}
