package service

import (
	"context"
	"time"

	v1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ProvenanceService 实现 CicdProvenanceServiceHTTPServer（版本的来源证明）。
type ProvenanceService struct {
	uc *biz.ProvenanceUsecase
}

// NewProvenanceService new a ProvenanceService.
func NewProvenanceService(uc *biz.ProvenanceUsecase) *ProvenanceService {
	return &ProvenanceService{uc: uc}
}

// GetCicdVersionProvenance implements proto CicdProvenanceService/GetCicdVersionProvenance.
func (s *ProvenanceService) GetCicdVersionProvenance(ctx context.Context, req *v1.GetCicdVersionProvenanceRequest) (*v1.GetCicdVersionProvenanceResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	p, err := s.uc.Get(ctx, userID, req.GetVersionId())
	if err != nil {
		return nil, err
	}
	v := p.Version
	resp := &v1.GetCicdVersionProvenanceResponse{
		Version: &v1.CicdProvenanceVersion{
			Id: v.ID, AppId: v.AppID, AppName: p.AppName, Name: v.Name, Kind: v.Kind, Image: v.Image, Digest: v.Digest, ImageRef: v.ImageRef(),
			CommitSha: v.CommitSHA, Ref: v.Ref, CreateTime: timestamppb.New(v.CreateTime),
		},
		Source:        &v1.CicdProvenanceSource{RepoUrl: p.Source.RepoURL, CommitSha: p.Source.Commit, Ref: p.Source.Ref, Protected: p.Source.Protected},
		StatementJson: p.StatementJSON, VerifyCommand: p.VerifyCommand, VerifyAttestationCommand: p.VerifyAttestationCommand,
	}
	if b := p.Build; b != nil {
		resp.Build = &v1.CicdProvenanceBuild{
			RunId: b.RunID, RunNumber: b.RunNumber, PipelineId: b.PipelineID, PipelineName: b.PipelineName, Trigger: b.Trigger, Actor: b.Actor, ActorName: b.ActorName,
			JobName: b.JobName, RunnerId: b.RunnerID, RunnerName: b.RunnerName, StartTime: protoTime(b.StartTime), FinishTime: protoTime(b.FinishTime),
		}
	}
	if sb := p.SBOM; sb != nil {
		resp.Sbom = &v1.CicdProvenanceSbom{
			Format: sb.Format, Artifact: sb.Artifact, RunId: p.SBOMRunID, Sha256: sb.Sha256, Components: sb.Components, Attested: sb.Attested,
			ArtifactExpireTime: protoTime(p.SBOMExpireTime),
		}
	}
	if sig := p.Signature; sig != nil {
		resp.Signature = &v1.CicdProvenanceSignature{
			Digest: sig.Digest, VerifiedDigestMatch: p.DigestMatch, KeyFingerprint: sig.KeyFingerprint, Credential: sig.Credential, Provenance: sig.Provenance,
		}
		if t, err := time.Parse(time.RFC3339, sig.SignedAt); err == nil {
			resp.Signature.SignedAt = timestamppb.New(t)
		}
	}
	for _, d := range p.Deployments {
		resp.Deployments = append(resp.Deployments, &v1.CicdProvenanceDeployment{
			ReleaseId: d.ReleaseID, EnvId: d.EnvID, EnvName: d.EnvName, EnvClass: d.EnvClass, Kind: d.Kind, Status: d.Status, Actor: d.Actor, ActorName: d.ActorName,
			TicketId: d.TicketID, TicketNumber: d.TicketNumber, Current: d.Current, CreateTime: timestamppb.New(d.CreateTime), FinishTime: protoTime(d.FinishTime),
		})
	}
	return resp, nil
}
