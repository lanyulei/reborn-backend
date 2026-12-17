package service

import (
	"testing"

	v1 "github.com/lanyulei/reborn/backend/core/api/provision/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// 临时凭据签发配置在接口与业务层之间不丢：请求里带了就传到业务层，业务层有就回到响应里；
// 没配置时两边都是 nil，派生的 write_fenceable 为假。
func TestAccountWriteSTSPassesThrough(t *testing.T) {
	cases := []struct {
		name string
		in   *v1.ProvisionWriteSTS
		want *pc.WriteSTS
	}{
		{
			name: "configured",
			in:   &v1.ProvisionWriteSTS{Kind: pc.STSAliyun, RoleArn: "acs:ram::1234567890:role/reborn", MaxDurationSeconds: 7200},
			want: &pc.WriteSTS{Kind: pc.STSAliyun, RoleARN: "acs:ram::1234567890:role/reborn", MaxDurationSeconds: 7200},
		},
		{
			name: "with region",
			in:   &v1.ProvisionWriteSTS{Kind: pc.STSTencent, RoleArn: "qcs::cam::uin/1:roleName/reborn", MaxDurationSeconds: 3600, Region: "ap-guangzhou"},
			want: &pc.WriteSTS{Kind: pc.STSTencent, RoleARN: "qcs::cam::uin/1:roleName/reborn", MaxDurationSeconds: 3600, Region: "ap-guangzhou"},
		},
		{name: "not configured"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := toAccountInput(&v1.ProvisionAccountSpec{Name: "a", WriteFenceable: true, WriteSts: tc.in})
			if tc.want == nil {
				if in.WriteSTS != nil {
					t.Fatalf("WriteSTS: want nil, got %+v", in.WriteSTS)
				}
			} else if *in.WriteSTS != *tc.want {
				t.Fatalf("WriteSTS: want %+v, got %+v", tc.want, in.WriteSTS)
			}
			// 业务层的派生规则（配置了签发 = 可围栏）回到响应后保持一致。
			out := toProtoAccount(&biz.Account{WriteSTS: in.WriteSTS, WriteFenceable: in.WriteSTS != nil}).GetSpec()
			if got, want := out.GetWriteFenceable(), tc.want != nil; got != want {
				t.Fatalf("write_fenceable: want %v, got %v", want, got)
			}
			if tc.want == nil {
				if out.GetWriteSts() != nil {
					t.Fatalf("write_sts: want nil, got %+v", out.GetWriteSts())
				}
				return
			}
			if got := toBizWriteSTS(out.GetWriteSts()); *got != *tc.want {
				t.Fatalf("write_sts round trip: want %+v, got %+v", tc.want, got)
			}
		})
	}
}
