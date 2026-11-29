import aws from "./assets/providers/aws.svg";
import kubernetes from "./assets/providers/kubernetes.svg";
import lambda from "./assets/providers/lambda.svg";
import modal from "./assets/providers/modal.svg";
import runpod from "./assets/providers/runpod.png";

// Each provider's own full-colour mark (sources in assets/providers/README.md). They are drawn on
// a white tile in both themes, because the marks are made for light backgrounds: AWS's wordmark is
// dark ink. bleed marks are square icons with their own background, so they fill the tile.
export const PROVIDER_LOGOS: Record<string, { title: string; src: string; bleed?: boolean }> = {
  aws: { title: "Amazon Web Services", src: aws },
  kubernetes: { title: "Kubernetes", src: kubernetes },
  modal: { title: "Modal", src: modal },
  lambda: { title: "Lambda", src: lambda },
  runpod: { title: "RunPod", src: runpod, bleed: true },
};
