import tempfile,unittest
from pathlib import Path
from app import Pipeline,create_app
from fastapi.testclient import TestClient
EVENT={'id':'evt-1','timestamp':'2025-01-01T10:00:00Z','category':' Books ','amount':12,'quantity':2}
class Tests(unittest.TestCase):
    def test_etl(self):
        with tempfile.TemporaryDirectory() as d:
            p=Pipeline(Path(d)/'test.db')
            self.assertEqual(p.ingest(EVENT),'inserted')
            self.assertEqual(p.ingest(EVENT),'duplicate')
            self.assertEqual(p.ingest({**EVENT,'quantity':-1}),'invalid')
            self.assertEqual(p.analytics(),{'categories':[{'category':'books','events':1,'revenue':24.0}],'dead_letters':1})
            self.assertEqual(p.stream(['invalid!'])['invalid'],1)
    def test_api(self):
        with tempfile.TemporaryDirectory() as d:
            c=TestClient(create_app(Path(d)/'other.db'))
            self.assertEqual(c.post('/events',json=[EVENT,EVENT]).json(),{'inserted':1,'duplicate':1,'invalid':0})
            self.assertEqual(c.get('/analytics').status_code,200)
