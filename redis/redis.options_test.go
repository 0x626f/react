package redis

import "testing"

func TestOptionsBuildersReplaceAndReturnTheOptions(t *testing.T) {
	options := Options()
	if options.streams {
		t.Fatal("streams are on by default")
	}
	if options.WithStreams(true) != options || !options.streams {
		t.Fatal("WithStreams(true) did not enable the streams on the same options")
	}
	if options.WithStreams(false) != options || options.streams {
		t.Fatal("WithStreams(false) did not disable the streams on the same options")
	}
}
