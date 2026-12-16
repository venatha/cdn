package main

import "cdn/pkg/filters"

func buildRequest(filterList []filters.RequestFilter, final filters.HandlerFunc) filters.HandlerFunc {
	h := final
	for i := len(filterList) - 1; i >= 0; i-- {
		f := filterList[i]
		next := h
		h = func(c *filters.Context) { f.HandleRequest(c, next) }
	}
	return h
}

func buildResponse(filterList []filters.ResponseFilter, final filters.HandlerFunc) filters.HandlerFunc {
	h := final
	for i := len(filterList) - 1; i >= 0; i-- {
		f := filterList[i]
		next := h
		h = func(c *filters.Context) { f.HandleResponse(c, next) }
	}
	return h
}
