package response

import (
	"net/http"

	"github.com/go-chi/render"
)

// JSON writes a success body with the given status.
func JSON(w http.ResponseWriter, r *http.Request, status int, data any) {
	render.Status(r, status)
	render.JSON(w, r, data)
}
