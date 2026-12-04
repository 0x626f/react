package rest

import (
	"context"
	"net/http"
	"slices"
	"testing"
)

func TestCompilePatternTranslatesParametersToFiber(t *testing.T) {
	cases := []struct {
		path, fiber, key, wildcard string
	}{
		{"/", "/", "/", ""},
		{"/users", "/users", "/users", ""},
		{"/user/{id}/preferences", "/user/:id/preferences", "/user/{}/preferences", ""},
		{"/users/{id:int}", "/users/:id<int>", "/users/{:}", ""},
		{"/people/{age:min(18);max(120)}", "/people/:age<min(18);max(120)>", "/people/{:}", ""},
		{"/reports/{year?}", "/reports/:year?", "/reports/{}", ""},
		{"/reports/{year:int?}", "/reports/:year<int>?", "/reports/{:}", ""},
		{`/codes/{code:regex(^\d{3}$)}`, `/codes/:code<regex(^\d{3}$)>`, "/codes/{:}", ""},
		{"/keys/{key:regex(^a;b$)}", `/keys/:key<regex(^a\;b$)>`, "/keys/{:}", ""},
		{`/keys/{key:regex(^a\;b$);maxLen(3)}`, `/keys/:key<regex(^a\;b$);maxLen(3)>`, "/keys/{:}", ""},
		{"/times/{at:datetime(15:04)}", "/times/:at<datetime(15:04)>", "/times/{:}", ""},
		{"/files/{bucket}/{*path}", "/files/:bucket/*", "/files/{}/{*}", "path"},
		{"/v1.2/user-settings", "/v1.2/user-settings", "/v1.2/user-settings", ""},
		{"/Users/Me", "/Users/Me", "/users/me", ""},
		{"/scores/{n:range(-5,5)}", "/scores/:n<range(-5,5)>", "/scores/{:}", ""},
		{"/names/{name:betweenLen(2,8)}", "/names/:name<betweenLen(2,8)>", "/names/{:}", ""},
	}
	for _, test := range cases {
		t.Run(test.path, func(t *testing.T) {
			compiled, err := compilePattern(test.path)
			if err != nil {
				t.Fatalf("compilePattern(%q) = %v", test.path, err)
			}
			if compiled.fiber != test.fiber || compiled.key != test.key || compiled.wildcard != test.wildcard {
				t.Fatalf("compilePattern(%q) = %+v, want fiber %q, key %q, wildcard %q", test.path, compiled, test.fiber, test.key, test.wildcard)
			}
		})
	}
}

func TestCompilePatternRejectsMalformedPaths(t *testing.T) {
	for _, path := range []string{
		"",
		"users",
		"/users/",
		"/users//posts",
		"/users/:id",
		"/files/*",
		"/users/id{id}",
		"/users/{id}x",
		"/users/{id",
		"/users/{}",
		"/users/{1id}",
		"/users/{user-id}",
		"/users/{id}/{id}",
		"/users/{id?}/posts",
		"/files/{*path}/raw",
		"/files/{*}",
		"/users/{id:number}",
		"/users/{id:min(1}",
		"/users/{id:regex(\\d{4}}",
		"/days/{day:datetime(2006/01/02)}",
		"/users/{a}{b}",
		"/users/{id:min(1);}",
		"/users/{id:regex(<a>)}",
		"/users/{id:min}",
		"/users/{id:min()}",
		"/users/{id:min(one)}",
		"/users/{id:min(1,2)}",
		"/users/{id:int(3)}",
		"/users/{id:len(-1)}",
		"/users/{id:range(5,1)}",
		"/users/{id:betweenLen(1)}",
		"/users/{id:regex()}",
		"/users/{id:regex([0-9)}",
		"/days/{day:datetime}",
		"/days/{day:datetime(Jan 2, 2006)}",
	} {
		t.Run(path, func(t *testing.T) {
			if compiled, err := compilePattern(path); err == nil {
				t.Fatalf("compilePattern(%q) = %+v, want an error", path, compiled)
			}
		})
	}
}

func TestCompilePatternRanksSegmentsBySpecificity(t *testing.T) {
	compiled, err := compilePattern("/users/{id:int}/{name}/files/{*path}")
	if err != nil {
		t.Fatalf("compilePattern = %v", err)
	}
	if want := []int{literalRank, constrainedRank, parameterRank, literalRank, wildcardRank}; !slices.Equal(compiled.ranks, want) {
		t.Fatalf("ranks = %v, want %v", compiled.ranks, want)
	}
}

func TestMoreSpecificRoutesMatchFirstWhateverTheControllerOrder(t *testing.T) {
	route := func(_ context.Context, request IRequest) (IResponse, error) { return OK(request.Route()), nil }
	harness := mustCompose(t, Options().WithControllers(
		static("Files", MethodGet, NewResource("/files/{*path}"), route),
		static("Report", MethodGet, NewResource("/reports/{year?}"), route),
		static("User", MethodGet, NewResource("/users/{id}"), route),
		static("UserById", MethodGet, NewResource("/users/{id:int}"), route),
		static("Me", MethodGet, NewResource("/users/me"), route),
		static("Reports", MethodGet, NewResource("/reports"), route),
		static("Readme", MethodGet, NewResource("/files/README"), route),
	))

	for path, want := range map[string]string{
		"/users/me":      "/users/me",
		"/users/7":       "/users/{id:int}",
		"/users/ada":     "/users/{id}",
		"/reports":       "/reports",
		"/reports/2026":  "/reports/{year?}",
		"/files/README":  "/files/README",
		"/files/a/b.png": "/files/{*path}",
	} {
		harness.call(t, http.MethodGet, path, "").expect(t, http.StatusOK, want)
	}
}

func TestResourcePathsRouteWildcardsOptionalAndConstrainedParameters(t *testing.T) {
	echo := func(names ...string) func(context.Context, IRequest) (IResponse, error) {
		return func(_ context.Context, request IRequest) (IResponse, error) {
			values := map[string]string{"route": request.Route()}
			for _, name := range names {
				values[name] = request.Param(name)
			}
			return OK(values), nil
		}
	}
	harness := mustCompose(t, Options().WithPrefix("/api/v1").WithControllers(
		static("Preferences", MethodGet, NewResource("/user/{id}/preferences"), echo("id")),
		static("Order", MethodGet, NewResource("/orders/{id:int}"), echo("id")),
		static("Reports", MethodGet, NewResource("/reports/{year?}"), echo("year")),
		static("Files", MethodGet, NewResource("/files/{bucket}/{*path}"), echo("bucket", "path")),
		static("Codes", MethodGet, NewResource(`/codes/{code:regex(^\d{3}$)}`), echo("code")),
	))

	harness.call(t, http.MethodGet, "/api/v1/user/42/preferences", "").expect(t, http.StatusOK, `{"id":"42","route":"/api/v1/user/{id}/preferences"}`)
	harness.call(t, http.MethodGet, "/api/v1/orders/7", "").expect(t, http.StatusOK, `{"id":"7","route":"/api/v1/orders/{id:int}"}`)
	harness.call(t, http.MethodGet, "/api/v1/orders/seven", "").expect(t, http.StatusNotFound, `{"statusCode":404,"message":"Not Found"}`)
	harness.call(t, http.MethodGet, "/api/v1/reports/2026", "").expect(t, http.StatusOK, `{"route":"/api/v1/reports/{year?}","year":"2026"}`)
	harness.call(t, http.MethodGet, "/api/v1/reports", "").expect(t, http.StatusOK, `{"route":"/api/v1/reports/{year?}","year":""}`)
	harness.call(t, http.MethodGet, "/api/v1/codes/404", "").expect(t, http.StatusOK, `{"code":"404","route":"/api/v1/codes/{code:regex(^\\d{3}$)}"}`)
	harness.call(t, http.MethodGet, "/api/v1/codes/4044", "").expect(t, http.StatusNotFound, `{"statusCode":404,"message":"Not Found"}`)
	harness.call(t, http.MethodGet, "/api/v1/files/media/2026/12/cat.png", "").expect(t, http.StatusOK,
		`{"bucket":"media","path":"2026/12/cat.png","route":"/api/v1/files/{bucket}/{*path}"}`)
}
