package rest

import (
	"cmp"
	"fmt"
	"net/http"
	"strings"

	"github.com/0x626f/fiberext"
	"github.com/0x626f/react"
	"github.com/gofiber/fiber/v3"
)

// Response is the IResponse the package builds. Create it with Respond or a
// status helper and add headers with WithHeader.
type Response struct {
	status int
	header http.Header
	body   any
}

var _ IResponse = (*Response)(nil)

// Respond answers with status and body (see IResponse for how body is
// written).
func Respond(status int, body any) *Response {
	return &Response{status: status, header: http.Header{}, body: body}
}

// OK answers 200 with body.
func OK(body any) *Response { return Respond(http.StatusOK, body) }

// Created answers 201 with body.
func Created(body any) *Response { return Respond(http.StatusCreated, body) }

// Accepted answers 202 with body.
func Accepted(body any) *Response { return Respond(http.StatusAccepted, body) }

// NoContent answers 204 without a body.
func NoContent() *Response { return Respond(http.StatusNoContent, nil) }

// WithHeader adds value to the header key and returns the response.
func (response *Response) WithHeader(key, value string) *Response {
	response.Header().Add(key, value)
	return response
}

// Status is the response's HTTP status.
func (response *Response) Status() int { return response.status }

// Header is the response's header; changes to it change the response.
func (response *Response) Header() http.Header {
	if response.header == nil {
		response.header = http.Header{}
	}
	return response.header
}

// Body is what the server writes as the response body.
func (response *Response) Body() any { return response.body }

// write writes response to native; a nil response writes nothing, as the
// handler answered through native itself. It encodes the body before it
// writes anything, so that a body that fails to encode leaves the response
// untouched for the error answer.
func write(native fiberext.Context, response IResponse) error {
	if react.IsNil(response) {
		return nil
	}
	header := response.Header()
	var payload []byte
	contentType := header.Get(fiber.HeaderContentType)
	switch body := response.Body().(type) {
	case nil:
	case []byte:
		payload = body
	case string:
		payload = []byte(body)
		contentType = cmp.Or(contentType, fiber.MIMETextPlainCharsetUTF8)
	default:
		encoded, err := native.App().Config().JSONEncoder(body)
		if err != nil {
			return fmt.Errorf("rest: encode response body: %w", err)
		}
		payload = encoded
		contentType = cmp.Or(contentType, fiber.MIMEApplicationJSONCharsetUTF8)
	}
	for key, values := range header {
		if strings.EqualFold(key, fiber.HeaderVary) {
			// Vary adds to what the handlers listed, such as CORS's Origin: a
			// cache that ignored it would serve one origin's answer to another.
			native.Vary(varyFields(values)...)
			continue
		}
		for index, value := range values {
			if index == 0 {
				// Set replaces fiber's defaults, such as its text/plain
				// Content-Type, and what a handler set under the key.
				native.Set(key, value)
			} else {
				// Each further value is a line of its own: fiber's Append
				// would fold them into one, which breaks Set-Cookie.
				native.Response().Header.Add(key, value)
			}
		}
	}
	native.Status(cmp.Or(response.Status(), http.StatusOK))
	if response.Body() == nil {
		return nil
	}
	if contentType != "" {
		native.Set(fiber.HeaderContentType, contentType)
	}
	return native.Send(payload)
}

// varyFields are the field names the Vary values list, comma-separated.
func varyFields(values []string) []string {
	var fields []string
	for _, value := range values {
		for field := range strings.SplitSeq(value, ",") {
			if field = strings.TrimSpace(field); field != "" {
				fields = append(fields, field)
			}
		}
	}
	return fields
}
