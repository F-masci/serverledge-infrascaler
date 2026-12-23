package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/serverledge-faas/serverledge/internal/monitoring/model"
	"github.com/serverledge-faas/serverledge/internal/monitoring/store"
)

func Routes(ctx context.Context, e *echo.Echo, s *store.Store) {
	e.GET("/healthz", func(c echo.Context) error { return c.NoContent(http.StatusOK) })
	g := e.Group("/api/v1", func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			c.Response().Header().Set("Cache-Control", "no-store")
			return next(c)
		}
	})
	// Serialize the overview at most once per published revision. Network
	// writes use immutable bytes and never hold a store or cache lock.
	var cache struct {
		sync.Mutex
		revision uint64
		data     []byte
	}
	snapshot := func() ([]byte, error) {
		cache.Lock()
		defer cache.Unlock()
		rev, _ := s.Changes()
		if cache.data != nil && cache.revision == rev {
			return cache.data, nil
		}
		v := s.View()
		if len(v.Events) > 12 {
			v.Events = v.Events[:12]
		}
		data, err := json.Marshal(v)
		if err == nil {
			cache.revision = v.Revision
			cache.data = data
		}
		return data, err
	}
	g.GET("/snapshot", func(c echo.Context) error {
		data, err := snapshot()
		if err != nil {
			return err
		}
		return c.JSONBlob(200, data)
	})
	g.GET("/zone", func(c echo.Context) error { return c.JSON(200, s.View().Zone) })
	g.GET("/history", func(c echo.Context) error { return c.JSON(200, s.View().History) })
	g.GET("/topology", func(c echo.Context) error { return c.JSON(200, s.View().Components) })
	g.GET("/activity", func(c echo.Context) error { return c.JSON(200, s.View().Events) })
	for _, kind := range []model.Kind{model.Worker, model.LB, model.IC} {
		path := "/" + string(kind)
		g.GET(path, func(c echo.Context) error {
			rows := []model.Component{}
			for _, m := range s.View().Components {
				if m.Kind == kind {
					rows = append(rows, m)
				}
			}
			return c.JSON(200, rows)
		})
		g.GET(path+"/:id", func(c echo.Context) error {
			d, ok := s.Detail(string(kind) + "/" + c.Param("id"))
			if !ok {
				return echo.ErrNotFound
			}
			return c.JSON(200, d)
		})
	}
	g.GET("/functions", func(c echo.Context) error { return c.JSON(200, s.Functions()) })
	g.GET("/functions/:name", func(c echo.Context) error {
		name := c.Param("name")
		f := model.Function{Name: name}
		for _, row := range s.Functions() {
			if row.Name == name {
				f = row
				break
			}
		}
		history := s.FunctionHistory(name)
		if f.Workers == 0 && len(history) == 0 {
			return echo.ErrNotFound
		}
		return c.JSON(200, struct {
			model.Function
			History []model.FunctionPoint `json:"history"`
		}{f, history})
	})
	g.GET("/rings", func(c echo.Context) error {
		groups := map[string][]model.Component{}
		for _, m := range s.View().Components {
			if m.Kind != model.LB {
				groups[m.Ring] = append(groups[m.Ring], m)
			}
		}
		return c.JSON(200, groups)
	})
	g.GET("/rings/:id", func(c echo.Context) error {
		var rows []model.Component
		for _, m := range s.View().Components {
			if m.Kind != model.LB && m.Ring == c.Param("id") {
				rows = append(rows, m)
			}
		}
		if len(rows) == 0 {
			return echo.ErrNotFound
		}
		return c.JSON(200, rows)
	})
	// Always send the current revision on connect, including reconnects.
	g.GET("/events", func(c echo.Context) error {
		w := c.Response()
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("X-Accel-Buffering", "no")
		rc := http.NewResponseController(w.Writer)
		defer rc.SetWriteDeadline(time.Time{})
		var lastRev uint64
		sent := false
		for {
			rev, changed := s.Changes()
			rc.SetWriteDeadline(time.Now().Add(5 * time.Second))
			var err error
			if !sent || rev != lastRev {
				_, err = fmt.Fprintf(w, "id: %d\ndata: %d\n\n", rev, rev)
				lastRev = rev
				sent = true
			} else {
				_, err = fmt.Fprint(w, ": keepalive\n\n")
			}
			if err != nil {
				return nil
			}
			w.Flush()
			select {
			case <-ctx.Done():
				return nil
			case <-c.Request().Context().Done():
				return nil
			case <-changed:
			case <-time.After(15 * time.Second):
			}
		}
	})
}
