package ui

import (
	"reflect"
	"testing"

	"github.com/vesahyp/clavesa/internal/api"
	tuiservice "github.com/vesahyp/clavesa/internal/service"
)

// Every widget field crosses the API bridge both ways. The structs are
// copied field by field, so a new widget field that is added to one side
// only is dropped on save; this test sets every field of the service
// struct and fails on the one that does not come back.
func TestDashboardWidgetBridgeKeepsEveryField(t *testing.T) {
	var w tuiservice.DashboardWidget
	v := reflect.ValueOf(&w).Elem()
	for i := 0; i < v.NumField(); i++ {
		f := v.Field(i)
		name := v.Type().Field(i).Name
		if name == "SQL" || name == "Layout" {
			continue // SQL is decode-only legacy; Layout is set below
		}
		switch f.Kind() {
		case reflect.String:
			f.SetString("v-" + name)
		case reflect.Bool:
			f.SetBool(true)
		case reflect.Slice:
			f.Set(reflect.ValueOf([]string{"v-" + name}))
		default:
			t.Fatalf("field %s: kind %s has no test value; extend this test", name, f.Kind())
		}
	}
	w.Layout = tuiservice.DashboardWidgetLayout{X: 1, Y: 2, W: 3, H: 4}
	in := tuiservice.Dashboard{Slug: "s", Title: "t", Widgets: []tuiservice.DashboardWidget{w}}

	out := toServiceDashboard(toAPIDashboard(in))
	got := reflect.ValueOf(out.Widgets[0])
	for i := 0; i < got.NumField(); i++ {
		name := got.Type().Field(i).Name
		if !reflect.DeepEqual(got.Field(i).Interface(), v.Field(i).Interface()) {
			t.Errorf("widget field %s is lost across the API bridge: got %v", name, got.Field(i).Interface())
		}
	}
	// The API struct has no field the service struct lacks.
	at := reflect.TypeOf(api.DashboardWidget{})
	st := reflect.TypeOf(tuiservice.DashboardWidget{})
	for i := 0; i < at.NumField(); i++ {
		if _, ok := st.FieldByName(at.Field(i).Name); !ok {
			t.Errorf("api.DashboardWidget.%s has no service field", at.Field(i).Name)
		}
	}
}
