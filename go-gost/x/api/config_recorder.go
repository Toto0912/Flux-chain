package api

import (
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/go-gost/x/config"
	"github.com/go-gost/x/config/parsing"
	parser "github.com/go-gost/x/config/parsing/recorder"
	"github.com/go-gost/x/config/servicestate"
	"github.com/go-gost/x/registry"
)

// swagger:parameters createRecorderRequest
type createRecorderRequest struct {
	// in: body
	Data config.RecorderConfig `json:"data"`
}

// successful operation.
// swagger:response createRecorderResponse
type createRecorderResponse struct {
	Data Response
}

func createRecorder(ctx *gin.Context) {
	// swagger:route POST /config/recorders Recorder createRecorderRequest
	//
	// Create a new recorder, the name of the recorder must be unique in recorder list.
	//
	//     Security:
	//       basicAuth: []
	//
	//     Responses:
	//       200: createRecorderResponse

	changeRecorder(ctx, http.MethodPost)
}

// swagger:parameters updateRecorderRequest
type updateRecorderRequest struct {
	// in: path
	// required: true
	Recorder string `uri:"recorder" json:"recorder"`
	// in: body
	Data config.RecorderConfig `json:"data"`
}

// successful operation.
// swagger:response updateRecorderResponse
type updateRecorderResponse struct {
	Data Response
}

func updateRecorder(ctx *gin.Context) {
	// swagger:route PUT /config/recorders/{recorder} Recorder updateRecorderRequest
	//
	// Update recorder by name, the recorder must already exist.
	//
	//     Security:
	//       basicAuth: []
	//
	//     Responses:
	//       200: updateRecorderResponse

	changeRecorder(ctx, http.MethodPut)
}

// swagger:parameters deleteRecorderRequest
type deleteRecorderRequest struct {
	// in: path
	// required: true
	Recorder string `uri:"recorder" json:"recorder"`
}

// successful operation.
// swagger:response deleteRecorderResponse
type deleteRecorderResponse struct {
	Data Response
}

func deleteRecorder(ctx *gin.Context) {
	// swagger:route DELETE /config/recorders/{recorder} Recorder deleteRecorderRequest
	//
	// Delete recorder by name.
	//
	//     Security:
	//       basicAuth: []
	//
	//     Responses:
	//       200: deleteRecorderResponse

	changeRecorder(ctx, http.MethodDelete)
}

// Check the entire proposed set before opening or replacing a file. Serialize
// the check and publication with other recorder edits and full reloads.
func changeRecorder(ctx *gin.Context, method string) {
	var data config.RecorderConfig
	if method != http.MethodDelete {
		if err := ctx.ShouldBindJSON(&data); err != nil {
			writeError(ctx, NewError(http.StatusBadRequest, ErrCodeInvalid, err.Error()))
			return
		}
	}
	if method != http.MethodPost {
		data.Name = ctx.Param("recorder")
	}
	name := strings.TrimSpace(data.Name)
	if name == "" {
		writeError(ctx, NewError(http.StatusBadRequest, ErrCodeInvalid, "recorder name is required"))
		return
	}
	data.Name = name
	err := servicestate.WithConfigLock(func() error {
		cfg := config.Global()
		i := slices.IndexFunc(cfg.Recorders, func(c *config.RecorderConfig) bool {
			return c != nil && c.Name == name
		})
		exists := registry.RecorderRegistry().IsRegistered(name)
		if method == http.MethodPost {
			if exists || i >= 0 {
				return NewError(http.StatusBadRequest, ErrCodeDup, fmt.Sprintf("recorder %s already exists", name))
			}
			cfg.Recorders = append(cfg.Recorders, &data)
		} else if !exists || i < 0 {
			return NewError(http.StatusBadRequest, ErrCodeNotFound, fmt.Sprintf("recorder %s not found", name))
		} else if method == http.MethodDelete {
			cfg.Recorders = slices.Delete(cfg.Recorders, i, i+1)
			registry.RecorderRegistry().Unregister(name)
		} else {
			cfg.Recorders[i] = &data
		}
		if method != http.MethodDelete {
			if err := parsing.ValidateLogFiles(cfg); err != nil {
				return NewError(http.StatusBadRequest, ErrCodeInvalid, err.Error())
			}
			r, err := parser.Prepare(&data)
			if err != nil {
				if closer, ok := r.(io.Closer); ok {
					_ = closer.Close()
				}
				return NewError(http.StatusBadRequest, ErrCodeInvalid, err.Error())
			}
			if r == nil {
				return NewError(http.StatusBadRequest, ErrCodeInvalid, "recorder destination is required")
			}
			registry.SetRecorder(name, r)
		}
		return config.OnUpdate(func(c *config.Config) error {
			c.Recorders = cfg.Recorders
			return nil
		})
	})
	if err != nil {
		writeError(ctx, err)
		return
	}
	ctx.JSON(http.StatusOK, Response{Msg: "OK"})
}
