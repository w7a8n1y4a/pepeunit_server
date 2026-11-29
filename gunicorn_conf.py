from app.frameworks.http.logging import ServerLogging

logconfig_dict = ServerLogging.build()

accesslog = "-"
errorlog = "-"

loglevel = logconfig_dict["root"]["level"].lower()
