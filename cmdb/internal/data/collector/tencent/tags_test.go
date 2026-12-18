package tencent

import (
	"encoding/json"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

// 云上标签写进 cloud_tags：云服务器 / 云硬盘是 Tags，私有网络类是 TagSet，云数据库是 TagList（TagKey / TagValue）；
// 没有标签不写这个键。
func TestCloudTags(t *testing.T) {
	var in instance
	if err := json.Unmarshal([]byte(`{"InstanceId":"ins-1","Tags":[{"Key":"reborn_stack","Value":"s-1"}]}`), &in); err != nil {
		t.Fatal(err)
	}
	tags, _ := toResource(&in, "ap-guangzhou").Attrs[cmdbcontract.AttrCloudTags].(map[string]any)
	if tags["reborn_stack"] != "s-1" {
		t.Fatalf("instance cloud_tags = %#v", tags)
	}
	var v vpcItem
	if err := json.Unmarshal([]byte(`{"VpcId":"vpc-1","TagSet":[{"Key":"reborn_stack","Value":"s-2"}]}`), &v); err != nil || v.Tags["reborn_stack"] != "s-2" {
		t.Fatalf("vpc tags = %#v, err = %v", v.Tags, err)
	}
	var db dbInstance
	if err := json.Unmarshal([]byte(`{"InstanceId":"cdb-1","TagList":[{"TagKey":"reborn_stack","TagValue":"s-3"}]}`), &db); err != nil || db.Tags["reborn_stack"] != "s-3" {
		t.Fatalf("db tags = %#v, err = %v", db.Tags, err)
	}
	if _, ok := toResource(&instance{InstanceID: "ins-2"}, "ap-guangzhou").Attrs[cmdbcontract.AttrCloudTags]; ok {
		t.Fatal("untagged resource must not carry cloud_tags")
	}
}
