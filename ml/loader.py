"""MLflow pyfunc adapter for already validated, order-time vectors."""

from pathlib import Path

from ml.inference import Predictor


def _load_pyfunc(data_path):
    class Model:
        def predict(self, model_input, params=None):
            return predictor.score(model_input)

    predictor = Predictor.load(Path(data_path))
    return Model()
