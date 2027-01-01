package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	"ptah.run/provider-sdk/conformance"
	protocol "ptah.run/provider-sdk/protocol/experimental"
)

// fixtureFile is the JSON form of what the suite works with. A request, a
// unit and a render request are the protocol's messages in their JSON
// mapping, so a provider in any language writes them.
type fixtureFile struct {
	Calls []struct {
		Name    string          `json:"name"`
		Method  string          `json:"method"`
		Request json.RawMessage `json:"request"`
		Refused bool            `json:"refused"`
		Reply   json.RawMessage `json:"reply"`
	} `json:"calls"`
	Models []conformance.ModelIdentity `json:"models"`
	Live   struct {
		Schemas        []string `json:"schemas"`
		LockName       string   `json:"lock_name"`
		InProcessLocks bool     `json:"in_process_locks"`
		Changes        []struct {
			Name   string            `json:"name"`
			Apply  fixtureStep       `json:"apply"`
			Revert fixtureStep       `json:"revert"`
			Tables []json.RawMessage `json:"tables"`
		} `json:"changes"`
		Refused []json.RawMessage `json:"refused"`
		Calls   []struct {
			Name    string          `json:"name"`
			Method  string          `json:"method"`
			Request json.RawMessage `json:"request"`
			Refused bool            `json:"refused"`
		} `json:"calls"`
	} `json:"live"`
}

type fixtureStep struct {
	Render json.RawMessage   `json:"render"`
	Units  []json.RawMessage `json:"units"`
}

// fixtures is a decoded fixture file.
type fixtures struct {
	calls    []conformance.Call
	models   []conformance.ModelIdentity
	schemas  []string
	lockName string
	// inProcessLocks is live.in_process_locks: see conformance.Live.InProcessLocks.
	inProcessLocks bool
	changes        []conformance.Change
	refused        []*protocol.Unit
	liveCalls      []conformance.LiveCall
}

func readFixtures(path string) (*fixtures, error) {
	content, err := os.ReadFile(path) // #nosec G304 -- the operator names the fixture file
	if err != nil {
		return nil, fmt.Errorf("read the fixtures: %w", err)
	}
	var file fixtureFile
	decoder := json.NewDecoder(bytes.NewReader(content))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&file); err != nil {
		return nil, fmt.Errorf("decode the fixtures: %w", err)
	}
	if err := decoder.Decode(new(json.RawMessage)); !errors.Is(err, io.EOF) {
		return nil, errors.New("decode the fixtures: trailing content after the fixture object")
	}
	loaded := &fixtures{models: file.Models, schemas: file.Live.Schemas, lockName: file.Live.LockName, inProcessLocks: file.Live.InProcessLocks}
	for _, call := range file.Calls {
		request, err := methodRequest(call.Method, call.Request)
		if err != nil {
			return nil, fmt.Errorf("call %s: %w", call.Name, err)
		}
		reply, err := methodReply(call.Method, call.Reply)
		if err != nil {
			return nil, fmt.Errorf("call %s: %w", call.Name, err)
		}
		loaded.calls = append(loaded.calls, conformance.Call{Name: call.Name, Request: request, Refused: call.Refused, Reply: reply})
	}
	for _, change := range file.Live.Changes {
		apply, err := decodeStep(change.Apply)
		if err != nil {
			return nil, fmt.Errorf("change %s: %w", change.Name, err)
		}
		revert, err := decodeStep(change.Revert)
		if err != nil {
			return nil, fmt.Errorf("change %s: %w", change.Name, err)
		}
		tables, err := decodeMessages[protocol.Table](change.Tables, "a table")
		if err != nil {
			return nil, fmt.Errorf("change %s: %w", change.Name, err)
		}
		loaded.changes = append(loaded.changes, conformance.Change{Name: change.Name, Apply: apply, Revert: revert, Tables: tables})
	}
	if loaded.refused, err = decodeMessages[protocol.Unit](file.Live.Refused, "a unit"); err != nil {
		return nil, fmt.Errorf("refused units: %w", err)
	}
	for _, call := range file.Live.Calls {
		request, err := methodRequest(call.Method, call.Request)
		if err != nil {
			return nil, fmt.Errorf("live call %s: %w", call.Name, err)
		}
		if err := checkSessionBound(request); err != nil {
			return nil, fmt.Errorf("live call %s: %w", call.Name, err)
		}
		loaded.liveCalls = append(loaded.liveCalls, conformance.LiveCall{Name: call.Name, Refused: call.Refused,
			Request: func(session *protocol.Session) proto.Message { return inSession(request, session.GetId()) }})
	}
	return loaded, nil
}

// sessionID returns the message of a session-bound request that holds its
// session ID, the request itself or its scope, and the field that holds it.
func sessionID(request protoreflect.Message) (protoreflect.Message, protoreflect.FieldDescriptor) {
	if field := request.Descriptor().Fields().ByName("session_id"); field != nil {
		return request, field
	}
	scope := request.Descriptor().Fields().ByName("scope")
	if scope == nil || scope.Message() == nil {
		return nil, nil
	}
	field := scope.Message().Fields().ByName("session_id")
	if field == nil {
		return nil, nil
	}
	return request.Mutable(scope).Message(), field
}

// checkSessionBound refuses a request without a place for a session ID, and
// one that states an ID: the suite opens the session and fills it in.
func checkSessionBound(request proto.Message) error {
	holder, field := sessionID(request.ProtoReflect())
	if holder == nil {
		return fmt.Errorf("a %s is not bound to a session; put it in the offline calls", request.ProtoReflect().Descriptor().Name())
	}
	if holder.Has(field) {
		return errors.New("the request states a session ID, which the suite fills in after it opens the session")
	}
	return nil
}

// inSession is request for the session id names.
func inSession(request proto.Message, id string) proto.Message {
	bound := proto.CloneOf(request)
	holder, field := sessionID(bound.ProtoReflect())
	holder.Set(field, protoreflect.ValueOfString(id))
	return bound
}

// methodRequest decodes the request of a method of the provider service.
func methodRequest(method string, raw json.RawMessage) (proto.Message, error) {
	descriptor, err := serviceMethod(method)
	if err != nil {
		return nil, err
	}
	return decodeMessage(descriptor.Input(), raw, "the "+method+" request")
}

// methodReply decodes the reply a call expects of a method, or nil for a call
// that states none.
func methodReply(method string, raw json.RawMessage) (proto.Message, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	descriptor, err := serviceMethod(method)
	if err != nil {
		return nil, err
	}
	return decodeMessage(descriptor.Output(), raw, "the "+method+" reply")
}

func serviceMethod(name string) (protoreflect.MethodDescriptor, error) {
	service := protocol.File_protocol_experimental_provider_proto.Services().ByName("Provider")
	descriptor := service.Methods().ByName(protoreflect.Name(name))
	if descriptor == nil {
		return nil, fmt.Errorf("the provider service has no method %q", name)
	}
	return descriptor, nil
}

func decodeMessage(descriptor protoreflect.MessageDescriptor, raw json.RawMessage, what string) (proto.Message, error) {
	found, err := protoregistry.GlobalTypes.FindMessageByName(descriptor.FullName())
	if err != nil {
		return nil, err
	}
	message := found.New().Interface()
	if err := protojson.Unmarshal(raw, message); err != nil {
		return nil, fmt.Errorf("decode %s: %w", what, err)
	}
	return message, nil
}

func decodeStep(step fixtureStep) (conformance.Step, error) {
	var decoded conformance.Step
	if len(step.Render) != 0 {
		if step.Units != nil {
			return decoded, errors.New("a step cannot specify both render and units")
		}
		decoded.Render = &protocol.RenderRequest{}
		if err := protojson.Unmarshal(step.Render, decoded.Render); err != nil {
			return decoded, fmt.Errorf("decode the render request: %w", err)
		}
	}
	units, err := decodeMessages[protocol.Unit](step.Units, "a unit")
	decoded.Units = units
	return decoded, err
}

// decodeMessages decodes a list of one kind of message, which what names in
// an error.
func decodeMessages[M any, P interface {
	*M
	proto.Message
}](raw []json.RawMessage, what string) ([]P, error) {
	messages := make([]P, 0, len(raw))
	for _, entry := range raw {
		message := P(new(M))
		if err := protojson.Unmarshal(entry, message); err != nil {
			return nil, fmt.Errorf("decode %s: %w", what, err)
		}
		messages = append(messages, message)
	}
	return messages, nil
}
