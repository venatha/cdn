package cache

import (
	"io"
	"net/http"
)

func serve(w http.ResponseWriter, obj *Object) error {
	defer obj.Close()

	h := w.Header()
	for k, v := range obj.Header.Clone() {
		h[k] = v
	}
	w.WriteHeader(obj.Status)

	if obj.File == nil {
		_, err := w.Write(obj.Body)
		return err
	}
	_, err := io.Copy(w, io.NewSectionReader(obj.File, obj.Offset, obj.Size))
	return err
}
