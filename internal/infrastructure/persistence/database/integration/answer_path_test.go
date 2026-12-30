package integration

import "testing"

func TestKeyedAnswer(t *testing.T) {
	a := map[string]any{"key": "title", "value": "Alpha"}
	b := map[string]any{"key": "other", "value": 17}
	for _, list := range [][]any{{a, b}, {b, a}, {b}, {a, a}, nil} {
		got, ok := integrationPayloadPath(map[string]any{"fields": list}, "fields.@title.value")
		want := len(list) == 2 && list[1].(map[string]any)["key"] != list[0].(map[string]any)["key"]
		if ok != want || ok && got != "Alpha" {
			t.Fatal(list, got)
		}
	}
}
