package runner

import (
	"testing"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// 报错归类：两家云与执行器的常见报错归到对应的类别；越具体的越先（限流先于配额、认证先于通用词）；
// 认不出的返回空串，而不是硬塞一类。
func TestFailureCategory(t *testing.T) {
	cases := []struct {
		text string
		want string
	}{
		// 阿里云
		{"[404] AliyunGoSDKWrongResponse ErrCode: InvalidInstanceId.NotFound ErrMessage: The specified InstanceId does not exist", pc.ErrCatNotFound},
		{"Error: [403] Forbidden.ErrMessage: NoPermission: the ram user is not authorized to perform this operation", pc.ErrCatPermission},
		{"Error: [400] InvalidParameterValue ErrMessage: The specified ZoneId does not support the specified InstanceType", pc.ErrCatInvalidParam},
		{"Error: [403] OperationDenied.NoStock ErrMessage: The requested resource is sold out in the specified zone", pc.ErrCatOutOfStock},
		{"Error: [403] Throttling.ErrMessage: Requests rate too high", pc.ErrCatThrottled},
		{"Error: [403] LimitExceeded.ErrMessage: The number of instances exceeds the quota", pc.ErrCatQuota},
		{"Error: [403] Forbidden.ErrMessage: User not authorized to operate on the specified resource", pc.ErrCatPermission},
		{"Error: [409] IncorrectInstanceStatus ErrMessage: The current status of the instance does not support this operation", pc.ErrCatConflict},
		// 腾讯云
		{"Error: [TencentCloudSDKError] Code: AuthFailure.SignatureFailure ErrMessage: The provided credentials could not be validated", pc.ErrCatPermission},
		{"Error: [TencentCloudSDKError] Code: RequestLimitExceeded ErrMessage: Interface rate limiting", pc.ErrCatThrottled},
		{"Error: [TencentCloudSDKError] Code: ResourceInsufficient.SpecifiedInstanceType ErrMessage: The specified instance type is sold out", pc.ErrCatOutOfStock},
		{"Error: [TencentCloudSDKError] Code: LimitExceeded.ErrMessage: You've reached the quota", pc.ErrCatQuota},
		{"Error: [TencentCloudSDKError] Code: InvalidParameterValue.ZoneNotSupported ErrMessage: zone not supported", pc.ErrCatInvalidParam},
		{"Error: [TencentCloudSDKError] Code: ResourceNotFound.Instance ErrMessage: instance not found", pc.ErrCatNotFound},
		{"Error: [TencentCloudSDKError] Code: UnsupportedOperation ErrMessage: operation not supported", pc.ErrCatInvalidParam},
		{"Error: [TencentCloudSDKError] Code: InternalError.ErrMessage: internal error", ""},
		// 执行器与网络
		{"Error: Query available resource failed. Please try again later. (RequestID: 1) registry.opentofu.org/hashicorp/alicloud: timeout while connecting", pc.ErrCatTimeout},
		{"dial tcp 10.0.0.1:443: connect: connection refused", pc.ErrCatTimeout},
		{"Saved plan is stale", ""},
		{"", ""},
		// 优先级：同一个报错里同时出现两个词时取更具体的。
		{"RequestLimitExceeded: quota is 100 per second", pc.ErrCatThrottled},
		{"403 Forbidden: InvalidParameterValue not allowed", pc.ErrCatPermission},
	}
	for _, tc := range cases {
		if got := failureCategory(tc.text); got != tc.want {
			t.Errorf("failureCategory(%q) = %q, want %q", tc.text, got, tc.want)
		}
	}
}
