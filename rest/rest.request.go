package rest

import (
	"context"
	"fmt"
	"reflect"
	"slices"

	"github.com/0x626f/fiberext"
	"github.com/0x626f/react"
)

// nativeRequest is the IRequest of one fiber context.
type nativeRequest struct {
	native    fiberext.Context
	resource  *Resource
	operation *Operation
	// route is the matched pattern with the prefix; wildcard names its
	// {*name} parameter, which fiber keeps under "*".
	route    string
	wildcard string
}

var _ IRequest = (*nativeRequest)(nil)

func (request *nativeRequest) RequestId() string {
	return requestIdOf(request.native)
}

func (request *nativeRequest) Method() string { return request.native.Method() }

func (request *nativeRequest) Path() string { return request.native.Path() }

func (request *nativeRequest) Route() string { return request.route }

func (request *nativeRequest) Resource() *Resource { return request.resource }

func (request *nativeRequest) Operation() *Operation { return request.operation }

func (request *nativeRequest) Param(name string) string {
	if name != "" && name == request.wildcard {
		name = "*"
	}
	return fiberext.GetParam(request.native, name)
}

func (request *nativeRequest) Query(name string) string {
	return fiberext.GetQueryArg(request.native, name)
}

func (request *nativeRequest) Header(name string) string { return request.native.Get(name) }

func (request *nativeRequest) Body() []byte { return slices.Clone(request.native.Body()) }

func (request *nativeRequest) Value(key any) any { return request.native.Locals(key) }

func (request *nativeRequest) SetValue(key, value any) { request.native.Locals(key, value) }

func (request *nativeRequest) Native() fiberext.Context { return request.native }

// Body decodes the request body into a T by its Content-Type (JSON, XML,
// form), then runs pipes and Validate (see IValidator). An empty body is the
// zero T, still piped and validated, except for a pointer T: a nil T is a
// 400 Exception, as the pipes and Validate would dereference it. A decoding
// failure is a 400 Exception.
func Body[T any](ctx context.Context, request IRequest, pipes ...IPipe[T]) (T, error) {
	if reflect.TypeFor[T]().Kind() == reflect.Pointer && !request.Native().HasBody() {
		return react.Zero[T](), BadRequest("")
	}
	return bind(ctx, request, decodeBody, pipes)
}

// Query decodes the query string into a T by its `query` struct tags, then
// runs pipes and Validate (see IValidator). A decoding failure is a 400
// Exception.
func Query[T any](ctx context.Context, request IRequest, pipes ...IPipe[T]) (T, error) {
	return bind(ctx, request, decodeQuery, pipes)
}

// Params decodes the path parameters into a T by its `uri` struct tags
// (`uri:"id"` for {id}), then runs pipes and Validate (see IValidator). A
// {*name} wildcard is not decoded: read it with request.Param(name). A
// decoding failure is a 400 Exception.
func Params[T any](ctx context.Context, request IRequest, pipes ...IPipe[T]) (T, error) {
	return bind(ctx, request, decodeParams, pipes)
}

// decodeBody decodes the request body into target; with no body it leaves
// target as it is.
func decodeBody(native fiberext.Context, target any) error {
	if !native.HasBody() {
		return nil
	}
	return native.Bind().Body(target)
}

func decodeQuery(native fiberext.Context, target any) error { return native.Bind().Query(target) }

func decodeParams(native fiberext.Context, target any) error { return native.Bind().URI(target) }

// bind decodes into a T with decode, pipes the value and validates it. A
// pointer T is decoded into a new value it points to, never nil: fiber's
// query, URI and form binders reject a pointer to a pointer. A decoding
// failure is a 400 Exception. A pipe's error is returned as it is (see
// IPipe), and a pipe that returns a nil pointer T fails the request as the
// server's error. A Validate error is a 400 with its message unless it is an
// *Exception, and a nil pointer returned as that error is no failure.
func bind[T any](
	ctx context.Context,
	request IRequest,
	decode func(native fiberext.Context, target any) error,
	pipes []IPipe[T],
) (T, error) {
	value := react.New[T]()
	target := any(&value)
	pointer := reflect.TypeFor[T]().Kind() == reflect.Pointer
	if pointer {
		target = value
	}
	if err := decode(request.Native(), target); err != nil {
		return react.Zero[T](), BadRequest("").WithCause(err)
	}
	for _, pipe := range pipes {
		var err error
		if value, err = pipe.Transform(ctx, value); err != nil {
			return react.Zero[T](), err
		}
		if pointer && react.IsNil(value) {
			return react.Zero[T](), fmt.Errorf("rest: pipe %T returned a nil %s", pipe, reflect.TypeFor[T]())
		}
	}
	validator, ok := any(value).(IValidator)
	if !ok {
		validator, ok = any(&value).(IValidator)
	}
	if ok {
		// A nil pointer returned as the error, such as a nil *Exception
		// variable, reports no failure.
		if err := validator.Validate(); !react.IsNil(err) {
			return react.Zero[T](), badRequest(err)
		}
	}
	return value, nil
}
