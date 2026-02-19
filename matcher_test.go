package emitter

import "testing"

func TestMatchesPatternASCII(t *testing.T) {
	if !matchesPattern("room.*", "room.status") {
		t.Fatal("expected room.* to match room.status")
	}
	if !matchesPattern("room.?x", "room.ux") {
		t.Fatal("expected room.?x to match room.ux")
	}
	if matchesPattern("room.?x", "room.uux") {
		t.Fatal("expected room.?x not to match room.uux")
	}
}

func TestMatchesPatternUnicodeBoundary(t *testing.T) {
	if !matchesPattern("你?", "你好") {
		t.Fatal("expected true: '?' matches one Unicode rune")
	}

	if matchesPattern("你???", "你好") {
		t.Fatal("expected false: three '?' require three runes")
	}
}

func TestMatchesPatternUnicodeWithStar(t *testing.T) {
	if !matchesPattern("房间.*.状态", "房间.一号.状态") {
		t.Fatal("expected Unicode pattern with '*' to match")
	}
	if matchesPattern("房间.?", "房间.你好") {
		t.Fatal("expected '?' to match exactly one rune")
	}
}
