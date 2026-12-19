"""The native plugins shipped by the host. Bundles cannot register Python code."""

from firestorm.plugins import agent, chit, forgejo, git, ledger, midden
from firestorm.plugins.protocol import PluginRegistry

PLUGINS = PluginRegistry((agent.PLUGIN, chit.PLUGIN, forgejo.PLUGIN, git.PLUGIN, ledger.PLUGIN, midden.PLUGIN))
