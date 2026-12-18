package aliyun

import (
	"encoding/json"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

// 云上标签写进 cloud_tags：ECS 的写法是 {"Tag":[{"TagKey","TagValue"}]}，专有网络是 {"Tag":[{"Key","Value"}]}；
// 没有标签不写这个键。
func TestCloudTags(t *testing.T) {
	var in instance
	if err := json.Unmarshal([]byte(`{"InstanceId":"i-1","Tags":{"Tag":[{"TagKey":"reborn_stack","TagValue":"s-1"}]}}`), &in); err != nil {
		t.Fatal(err)
	}
	tags, _ := toResource(&in, "cn-hangzhou").Attrs[cmdbcontract.AttrCloudTags].(map[string]any)
	if tags["reborn_stack"] != "s-1" {
		t.Fatalf("instance cloud_tags = %#v", tags)
	}
	var v vpcItem
	if err := json.Unmarshal([]byte(`{"VpcId":"vpc-1","Tags":{"Tag":[{"Key":"reborn_stack","Value":"s-2"}]}}`), &v); err != nil || v.Tags["reborn_stack"] != "s-2" {
		t.Fatalf("vpc tags = %#v, err = %v", v.Tags, err)
	}
	if _, ok := toResource(&instance{InstanceID: "i-2"}, "cn-hangzhou").Attrs[cmdbcontract.AttrCloudTags]; ok {
		t.Fatal("untagged resource must not carry cloud_tags")
	}
}
