# features/provider.py
from typing import Dict, Any
import abc

class FeatureProvider(abc.ABC):
    @abc.abstractmethod
    def fetch_online(self, keys: Dict[str, Any]) -> Dict[str, Any]:
        """Return a flat dict of features for the given entity keys."""
        raise NotImplementedError

