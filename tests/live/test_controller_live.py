from tools.administration import Deployment


def test_app_live(deployment: Deployment):
    report = deployment.run("live")
    assert report.success, report.summary()
