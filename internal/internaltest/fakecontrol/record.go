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

package fakecontrol

import (
	"context"
	"slices"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// Call is one request message that the gRPC server of Serve received.
type Call struct {
	// Method is the full gRPC method, such as "/ateapi.v1.Control/GetActor".
	Method string
	// Atespaces holds each non-empty atespace that the request names, at any
	// depth: the value of each string field named atespace (ObjectRef,
	// ResourceMetadata, ListActorsRequest), and the name of the Atespace
	// that a message field named atespace refers to (GetAtespaceRequest,
	// CreateAtespaceRequest).
	Atespaces []string
}

// Calls returns the request messages that the gRPC server of Serve
// received, in order of arrival. A stream adds one Call per message.
func (s *Server) Calls() []Call {
	s.callsMu.Lock()
	defer s.callsMu.Unlock()
	return slices.Clone(s.calls)
}

func (s *Server) record(method string, req any) {
	c := Call{Method: method}
	if m, ok := req.(proto.Message); ok {
		c.Atespaces = appendAtespaces(nil, m.ProtoReflect())
	}
	s.callsMu.Lock()
	s.calls = append(s.calls, c)
	s.callsMu.Unlock()
}

func (s *Server) recordUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	s.record(info.FullMethod, req)
	return handler(ctx, req)
}

func (s *Server) recordStream(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	return handler(srv, &recordedStream{ServerStream: ss, s: s, method: info.FullMethod})
}

// recordedStream records each message that the handler receives.
type recordedStream struct {
	grpc.ServerStream
	s      *Server
	method string
}

func (r *recordedStream) RecvMsg(m any) error {
	if err := r.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	r.s.record(r.method, m)
	return nil
}

// appendAtespaces appends the atespaces that m names (see Call.Atespaces).
func appendAtespaces(out []string, m protoreflect.Message) []string {
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsList():
			if fd.Message() != nil {
				l := v.List()
				for i := range l.Len() {
					out = appendAtespaces(out, l.Get(i).Message())
				}
			}
		case fd.IsMap():
			if fd.MapValue().Message() != nil {
				v.Map().Range(func(_ protoreflect.MapKey, mv protoreflect.Value) bool {
					out = appendAtespaces(out, mv.Message())
					return true
				})
			}
		case fd.Message() != nil:
			if fd.Name() == "atespace" {
				if name := resourceName(v.Message()); name != "" {
					out = append(out, name)
				}
			}
			out = appendAtespaces(out, v.Message())
		case fd.Name() == "atespace" && fd.Kind() == protoreflect.StringKind:
			if a := v.String(); a != "" {
				out = append(out, a)
			}
		}
		return true
	})
	return out
}

// resourceName returns the name of the resource that m refers to: the name
// field of an ObjectRef, or metadata.name of a resource such as Atespace.
func resourceName(m protoreflect.Message) string {
	fields := m.Descriptor().Fields()
	if fd := fields.ByName("name"); fd != nil && fd.Kind() == protoreflect.StringKind {
		return m.Get(fd).String()
	}
	if fd := fields.ByName("metadata"); fd != nil && fd.Message() != nil && m.Has(fd) {
		return resourceName(m.Get(fd).Message())
	}
	return ""
}
