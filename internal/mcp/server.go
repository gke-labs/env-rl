// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package mcp implements an MCP (Model Context Protocol) server using
// github.com/modelcontextprotocol/go-sdk/mcp, backed by FileSystemService
// and ProcessService gRPC clients.
package mcp

import (
	"context"
	"net/http"

	"github.com/gke-labs/env-rl/internal/ate"
	"github.com/gke-labs/env-rl/internal/tool"
	ateenvv1alpha "github.com/gke-labs/env-rl/proto/ateenv/v1alpha"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Server wraps an mcp.Server backed by a tool.Registry.
type Server struct {
	mcpServer *mcp.Server
}

// NewServer creates an MCP server using github.com/modelcontextprotocol/go-sdk.
func NewServer(reg *tool.Registry) *Server {
	mcpSrv := mcp.NewServer(&mcp.Implementation{
		Name:    "ate-env-api",
		Version: "1.0.0",
	}, nil)

	for _, t := range reg.Definitions() {
		mcpSrv.AddTool(t, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return reg.Invoke(ctx, req.Params.Name, req.Params.Arguments), nil
		})
	}

	return &Server{
		mcpServer: mcpSrv,
	}
}

// NewServerForClients creates an MCP server configured with tools backed by
// the provided FileSystemService and ProcessService gRPC clients.
func NewServerForClients(fsClient ateenvv1alpha.FileSystemServiceClient, procClient ateenvv1alpha.ProcessServiceClient) *Server {
	tools := NewTools(fsClient, procClient)
	reg := tool.NewRegistry()
	_ = reg.Register(tools...)
	return NewServer(reg)
}

// MCPServer returns the underlying mcp.Server instance.
func (s *Server) MCPServer() *mcp.Server {
	return s.mcpServer
}

// NewHandler returns an http.Handler that dynamically serves MCP requests for
// environment actors backed by client. Each request gets a server on the
// connection that client.DialGuest pools at that time, because a delete
// closes the pooled connection (AE-48).
func NewHandler(client *ate.Client) http.Handler {
	return mcp.NewStreamableHTTPHandler(func(r *http.Request) *mcp.Server {
		id := r.PathValue("id")
		if id == "" {
			return nil
		}
		atespace, ok := ate.AtespaceFromContext(r.Context())
		if !ok {
			atespace = r.URL.Query().Get("atespace")
			if atespace == "" {
				atespace = ate.DefaultAtespace
			}
		}
		conn, err := client.DialGuest(atespace, id)
		if err != nil {
			return nil
		}
		return NewServerForClients(ateenvv1alpha.NewFileSystemServiceClient(conn), ateenvv1alpha.NewProcessServiceClient(conn)).mcpServer
	}, &mcp.StreamableHTTPOptions{
		JSONResponse:               true,
		Stateless:                  true,
		DisableLocalhostProtection: true,
	})
}
