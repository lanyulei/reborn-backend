package service

import (
	"testing"

	v1 "github.com/lanyulei/reborn/backend/core/api/provision/v1"
)

// 列表按归属项目筛选：给了项目只列该项目下的；no_project 只列没有归属项目的；都没给不过滤。
// 「没有归属项目」必须是独立的开关——查询串里的空值到不了接口层，靠 project_id 传空串是筛不出来的。
func TestListFilterProject(t *testing.T) {
	id, empty, bad := "01a2490d-31cf-7c06-b524-f9bf52165ffb", "", "smoke"
	type want struct {
		project   string
		noProject bool
		wantErr   bool
	}
	cases := map[string]struct {
		req *v1.ListProvisionStacksRequest
		want
	}{
		"nothing given":            {req: &v1.ListProvisionStacksRequest{}},
		"project id":               {req: &v1.ListProvisionStacksRequest{ProjectId: &id}, want: want{project: id}},
		"no project switch":        {req: &v1.ListProvisionStacksRequest{NoProject: true}, want: want{noProject: true}},
		"switch wins over the id":  {req: &v1.ListProvisionStacksRequest{NoProject: true, ProjectId: &id}, want: want{noProject: true}},
		"empty id means no filter": {req: &v1.ListProvisionStacksRequest{ProjectId: &empty}},
		"not a uuid":               {req: &v1.ListProvisionStacksRequest{ProjectId: &bad}, want: want{wantErr: true}},
	}
	for name, c := range cases {
		f, err := listFilter(c.req)
		if (err != nil) != c.wantErr {
			t.Errorf("%s: err = %v, wantErr %v", name, err, c.wantErr)
		}
		if f.ProjectID != c.project || f.NoProject != c.noProject {
			t.Errorf("%s: filter = project %q / noProject %v, want %q / %v", name, f.ProjectID, f.NoProject, c.project, c.noProject)
		}
	}
}
