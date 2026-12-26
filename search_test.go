package main

import (
	"reflect"
	"testing"
)

func TestToTraditional(t *testing.T) {
	if got := toTraditional("长春路台北市"); got != "長春路臺北市" {
		t.Fatalf("toTraditional = %q", got)
	}
	if got := toTraditional("Southampton"); got != "Southampton" {
		t.Fatalf("ascii changed: %q", got)
	}
}

func TestSearchVariants(t *testing.T) {
	vs := searchVariants("台北市中山区长春路90号")
	want := []string{
		"台北市中山区长春路90号",
		"臺北市中山區長春路90號",
		"臺北市 中山區 長春路 90號",
		"台北市 中山区长春路 90号",
		"臺北市中山區長春路",
		"臺北市 中山區 長春路",
	}
	if !reflect.DeepEqual(vs, want) {
		t.Fatalf("variants = %#v", vs)
	}
}

func TestSpaceCJKAddress(t *testing.T) {
	if got := spaceCJKAddress("臺北市中山區長春路90號"); got != "臺北市 中山區 長春路 90號" {
		t.Fatalf("got %q", got)
	}
	if got := spaceCJKAddress("Southampton"); got != "Southampton" {
		t.Fatalf("got %q", got)
	}
}
