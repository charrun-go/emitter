package emitter

func containsWildcard(pattern string) bool {
	for i := 0; i < len(pattern); i++ {
		if pattern[i] == '*' || pattern[i] == '?' {
			return true
		}
	}
	return false
}

func matchesPattern(pattern, event string) bool {
	if isASCII(pattern) && isASCII(event) {
		return matchesPatternASCII(pattern, event)
	}
	return matchesPatternUnicode(pattern, event)
}

func isASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}

func matchesPatternASCII(pattern, event string) bool {
	pi, ei := 0, 0
	starIdx, matchIdx := -1, 0
	for ei < len(event) {
		if pi < len(pattern) && (pattern[pi] == event[ei] || pattern[pi] == '?') {
			pi++
			ei++
			continue
		}
		if pi < len(pattern) && pattern[pi] == '*' {
			starIdx = pi
			matchIdx = ei
			pi++
			continue
		}
		if starIdx != -1 {
			pi = starIdx + 1
			matchIdx++
			ei = matchIdx
			continue
		}
		return false
	}
	for pi < len(pattern) && pattern[pi] == '*' {
		pi++
	}
	return pi == len(pattern)
}

func matchesPatternUnicode(pattern, event string) bool {
	patternRunes := []rune(pattern)
	eventRunes := []rune(event)

	pi, ei := 0, 0
	starIdx, matchIdx := -1, 0
	for ei < len(eventRunes) {
		if pi < len(patternRunes) && (patternRunes[pi] == eventRunes[ei] || patternRunes[pi] == '?') {
			pi++
			ei++
			continue
		}
		if pi < len(patternRunes) && patternRunes[pi] == '*' {
			starIdx = pi
			matchIdx = ei
			pi++
			continue
		}
		if starIdx != -1 {
			pi = starIdx + 1
			matchIdx++
			ei = matchIdx
			continue
		}
		return false
	}
	for pi < len(patternRunes) && patternRunes[pi] == '*' {
		pi++
	}
	return pi == len(patternRunes)
}
