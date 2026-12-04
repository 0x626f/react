package rest

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
)

// createUser is a body that validates itself.
type createUser struct {
	Name string `json:"name"`
	Age  int    `json:"age"`
}

func (user *createUser) Validate() error {
	if user.Name == "" {
		return errors.New("name is required")
	}
	if user.Age < 0 {
		return UnprocessableEntity("age must not be negative").WithDetails(map[string]string{"field": "age"})
	}
	return nil
}

// page is a query without validation.
type page struct {
	Limit  int    `query:"limit"`
	Cursor string `query:"cursor"`
}

// userID is the route parameters of a user.
type userID struct {
	ID int `uri:"id"`
}

func TestBodyDecodesPipesAndValidates(t *testing.T) {
	trim := PipeFunc[createUser](func(_ context.Context, user createUser) (createUser, error) {
		user.Name = strings.TrimSpace(user.Name)
		return user, nil
	})
	harness := mustCompose(t, Options().WithControllers(
		static("CreateUser", MethodPost, NewResource("/users"), func(ctx context.Context, request IRequest) (IResponse, error) {
			user, err := Body(ctx, request, trim)
			if err != nil {
				return nil, err
			}
			return Created(user), nil
		}),
	))

	json := []string{"Content-Type", "application/json"}
	harness.call(t, http.MethodPost, "/users", `{"name":" Ada ","age":36}`, json...).expect(t, http.StatusCreated, `{"name":"Ada","age":36}`)
	harness.call(t, http.MethodPost, "/users", `{"name":"   "}`, json...).expect(t, http.StatusBadRequest, `{"statusCode":400,"message":"name is required"}`)
	harness.call(t, http.MethodPost, "/users", `{"name":"Ada","age":-1}`, json...).expect(t, http.StatusUnprocessableEntity, `{"statusCode":422,"message":"age must not be negative","details":{"field":"age"}}`)
	harness.call(t, http.MethodPost, "/users", `{"name":`, json...).expect(t, http.StatusBadRequest, `{"statusCode":400,"message":"Bad Request"}`)
}

// nilException returns its failure through a *Exception variable, which is
// nil when the input is valid.
type nilException struct {
	Name string `json:"name"`
}

func (input nilException) Validate() error {
	var failure *Exception
	if input.Name == "" {
		failure = BadRequest("name is required")
	}
	return failure
}

func TestValidateThatReturnsANilExceptionReportsNoFailure(t *testing.T) {
	harness := mustCompose(t, Options().WithControllers(
		static("Named", MethodPost, NewResource("/named"), func(ctx context.Context, request IRequest) (IResponse, error) {
			input, err := Body[nilException](ctx, request)
			if err != nil {
				return nil, err
			}
			return OK(input), nil
		}),
		static("NilException", MethodGet, NewResource("/nil-exception"), func(context.Context, IRequest) (IResponse, error) {
			var failure *Exception
			return nil, failure
		}),
	))

	json := []string{"Content-Type", "application/json"}
	harness.call(t, http.MethodPost, "/named", `{"name":"Ada"}`, json...).expect(t, http.StatusOK, `{"name":"Ada"}`)
	harness.call(t, http.MethodPost, "/named", `{"name":""}`, json...).expect(t, http.StatusBadRequest, `{"statusCode":400,"message":"name is required"}`)
	harness.call(t, http.MethodGet, "/nil-exception", "").expect(t, http.StatusInternalServerError, `{"statusCode":500,"message":"Internal Server Error"}`)
	if logged := strings.Join(harness.logger.logged(), "\n"); strings.Contains(logged, "panicked") {
		t.Fatalf("logged %q, want no panic", logged)
	}
}

func TestQueryAndParamsDecodeTaggedFields(t *testing.T) {
	positive := PipeFunc[userID](func(_ context.Context, id userID) (userID, error) {
		if id.ID <= 0 {
			return id, BadRequest("id must be positive")
		}
		return id, nil
	})
	harness := mustCompose(t, Options().WithControllers(
		static("UserPosts", MethodGet, NewResource("/users/{id}/posts"), func(ctx context.Context, request IRequest) (IResponse, error) {
			id, err := Params(ctx, request, positive)
			if err != nil {
				return nil, err
			}
			query, err := Query[page](ctx, request)
			if err != nil {
				return nil, err
			}
			return OK(map[string]any{"id": id.ID, "limit": query.Limit, "cursor": query.Cursor}), nil
		}),
	))

	harness.call(t, http.MethodGet, "/users/7/posts?limit=20&cursor=abc", "").expect(t, http.StatusOK, `{"cursor":"abc","id":7,"limit":20}`)
	harness.call(t, http.MethodGet, "/users/0/posts", "").expect(t, http.StatusBadRequest, `{"statusCode":400,"message":"id must be positive"}`)
	harness.call(t, http.MethodGet, "/users/seven/posts", "").expect(t, http.StatusBadRequest, `{"statusCode":400,"message":"Bad Request"}`)
}

func TestPipeFailuresThatAreNotExceptionsAnswer500WithoutTheirText(t *testing.T) {
	lookup := PipeFunc[userID](func(context.Context, userID) (userID, error) {
		return userID{}, errors.New("pgx: connection refused to 10.0.3.4:5432")
	})
	harness := mustCompose(t, Options().WithControllers(
		static("User", MethodGet, NewResource("/users/{id}"), func(ctx context.Context, request IRequest) (IResponse, error) {
			if _, err := Params(ctx, request, lookup); err != nil {
				return nil, err
			}
			return OK("found"), nil
		}),
	))

	harness.call(t, http.MethodGet, "/users/7", "").expect(t, http.StatusInternalServerError, `{"statusCode":500,"message":"Internal Server Error"}`)
	if logged := harness.logger.logged(); len(logged) != 1 || !strings.Contains(logged[0], "connection refused") {
		t.Fatalf("errors = %q, want the pipe's failure logged", logged)
	}
}

func TestRequestExposesTheMatchedRouteAndCopies(t *testing.T) {
	var kept []byte
	harness := mustCompose(t, Options().WithPrefix("/api").WithControllers(
		static("Echo", MethodPut, NewResource("/echo/{name}"), func(_ context.Context, request IRequest) (IResponse, error) {
			kept = request.Body()
			return OK(map[string]string{
				"method": request.Method(),
				"path":   request.Path(),
				"route":  request.Route(),
				"name":   request.Param("name"),
				"query":  request.Query("q"),
				"header": request.Header("X-Trace"),
			}), nil
		}),
	))

	harness.call(t, http.MethodPut, "/api/echo/ada?q=1", "payload", "X-Trace", "t-1").expect(t, http.StatusOK,
		`{"header":"t-1","method":"PUT","name":"ada","path":"/api/echo/ada","query":"1","route":"/api/echo/{name}"}`)
	harness.call(t, http.MethodPut, "/api/echo/bob", "overwritten?").expect(t, http.StatusOK,
		`{"header":"","method":"PUT","name":"bob","path":"/api/echo/bob","query":"","route":"/api/echo/{name}"}`)
	if string(kept) != "overwritten?" {
		t.Fatalf("kept body = %q, want the last request's body", kept)
	}
}

// profile validates through a pointer receiver, which dereferences it.
type profile struct {
	Name string `json:"name"`
}

func (profile *profile) Validate() error {
	if profile.Name == "" {
		return errors.New("name is required")
	}
	return nil
}

func TestBodyOfAPointerTypeRejectsAnEmptyBodyWith400(t *testing.T) {
	harness := mustCompose(t, Options().WithControllers(
		static("Profile", MethodPut, NewResource("/profile"), func(ctx context.Context, request IRequest) (IResponse, error) {
			body, err := Body[*profile](ctx, request)
			if err != nil {
				return nil, err
			}
			return OK(body.Name), nil
		}),
	))

	json := []string{"Content-Type", "application/json"}
	harness.call(t, http.MethodPut, "/profile", "", json...).expect(t, http.StatusBadRequest, `{"statusCode":400,"message":"Bad Request"}`)
	harness.call(t, http.MethodPut, "/profile", `{"name":"Ada"}`, json...).expect(t, http.StatusOK, "Ada")
	if logged := harness.logger.logged(); len(logged) != 0 {
		t.Fatalf("errors = %q, want none for client input", logged)
	}
}

// member is decoded from every source, and validates through a value
// receiver, which a nil *member could not call.
type member struct {
	Name string `json:"name" xml:"name" form:"name" query:"name" uri:"name"`
}

func (member member) Validate() error {
	if member.Name == "" {
		return errors.New("name is required")
	}
	return nil
}

func TestBindingsDecodePointerTypesFromEverySource(t *testing.T) {
	answer := func(member *member, err error) (IResponse, error) {
		if err != nil {
			return nil, err
		}
		return OK(member), nil
	}
	harness := mustCompose(t, Options().WithControllers(
		static("Query", MethodGet, NewResource("/query"), func(ctx context.Context, request IRequest) (IResponse, error) {
			return answer(Query[*member](ctx, request))
		}),
		static("Params", MethodGet, NewResource("/params/{name}"), func(ctx context.Context, request IRequest) (IResponse, error) {
			return answer(Params[*member](ctx, request))
		}),
		static("Body", MethodPost, NewResource("/body"), func(ctx context.Context, request IRequest) (IResponse, error) {
			return answer(Body[*member](ctx, request))
		}),
	))

	ada := `{"name":"Ada"}`
	harness.call(t, http.MethodGet, "/query?name=Ada", "").expect(t, http.StatusOK, ada)
	harness.call(t, http.MethodGet, "/query", "").expect(t, http.StatusBadRequest, `{"statusCode":400,"message":"name is required"}`)
	harness.call(t, http.MethodGet, "/params/Ada", "").expect(t, http.StatusOK, ada)
	harness.call(t, http.MethodPost, "/body", `{"name":"Ada"}`, "Content-Type", "application/json").expect(t, http.StatusOK, ada)
	harness.call(t, http.MethodPost, "/body", `<member><name>Ada</name></member>`, "Content-Type", "application/xml").expect(t, http.StatusOK, ada)
	harness.call(t, http.MethodPost, "/body", `name=Ada`, "Content-Type", "application/x-www-form-urlencoded").expect(t, http.StatusOK, ada)
	if logged := harness.logger.logged(); len(logged) != 0 {
		t.Fatalf("errors = %q, want none for client input", logged)
	}
}

func TestPipesThatReturnANilPointerFailAsTheServers(t *testing.T) {
	lost := PipeFunc[*profile](func(context.Context, *profile) (*profile, error) { return nil, nil })
	harness := mustCompose(t, Options().WithControllers(
		static("Profile", MethodPut, NewResource("/profile"), func(ctx context.Context, request IRequest) (IResponse, error) {
			body, err := Body(ctx, request, lost)
			if err != nil {
				return nil, err
			}
			return OK(body.Name), nil
		}),
	))

	harness.call(t, http.MethodPut, "/profile", `{"name":"Ada"}`, "Content-Type", "application/json").
		expect(t, http.StatusInternalServerError, `{"statusCode":500,"message":"Internal Server Error"}`)
	logged := strings.Join(harness.logger.logged(), "\n")
	if !strings.Contains(logged, "returned a nil *rest.profile") || strings.Contains(logged, "panicked") {
		t.Fatalf("logged %q, want the nil pipe result and no panic", logged)
	}
}
