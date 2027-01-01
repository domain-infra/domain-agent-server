from tools.administration import Deployment


def test_app_preflight(deployment: Deployment):
    report = deployment.run("preflight")
    assert report.success, report.summary()
