"""Environment-check policy. No game strategy, demonstrations, or training."""


class ObservePolicy:
    def __init__(self, context):
        self.steps = context.resume["state"].get("observations", 0)

    def step(self, frame):
        self.steps += 1
        return None

    def checkpoint(self):
        return {"state": {"observations": self.steps}, "artifacts": {}}


def observe(context):
    return ObservePolicy(context)
