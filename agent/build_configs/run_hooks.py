"""Run Frappe's after-build hooks for a single app, as `bench build` would.

Works on Frappe v13 and above:
- v15.123.0+ / v16.15.0+: uses Frappe's own `run_after_build_hook`.
- Older versions: runs the `after_build` / `after_app_build` hooks directly.
- v16.60.0+: also builds framework islands first, like `bench build`.
"""
import argparse
import importlib
import importlib.util

import frappe


def _run_after_build_hook_fallback(built_apps):
	"""Same behaviour as frappe.commands.utils.run_after_build_hook (v15.123+/v16)."""
	# after_build: runs only for the apps that were just built, with no arguments
	for app in built_apps:
		for fn in frappe.get_hooks("after_build", app_name=app):
			frappe.get_attr(fn)()

<<<<<<< HEAD
args = parser.parse_args()
# Initialize Frappe with an empty site string (exactly how bench build does it)
frappe.init("")
apps = [args.app]
try:
    from frappe.commands.utils import run_after_build_hook

    # frappe.bundler is v16+ and build_framework_islands is v16.60+; both raise ImportError when missing
    try:
        from frappe.bundler import build_framework_islands
    except ImportError:
        build_framework_islands = None

    if build_framework_islands:
        build_framework_islands(True)
    # Pass the list of apps you want to simulate as built
    run_after_build_hook(apps)
=======
	# after_app_build: runs for every app on the bench, with the list of built apps
	for app in frappe.get_all_apps():
		for fn in frappe.get_hooks("after_app_build", app_name=app):
			frappe.get_attr(fn)(built_apps)
>>>>>>> 522a0a0 (make run_hooks work on frappe <16)


def _get_run_after_build_hook():
	try:
		from frappe.commands.utils import run_after_build_hook
	except ImportError:
		return _run_after_build_hook_fallback
	return run_after_build_hook


def _get_build_framework_islands():
	# frappe.bundler only exists from v16.50.0 (it was frappe/build.py before).
	# Check it exists rather than catching ImportError, so a real import error
	# inside the module isn't silently hidden.
	if importlib.util.find_spec("frappe.bundler") is None:
		return None
	bundler = importlib.import_module("frappe.bundler")
	return getattr(bundler, "build_framework_islands", None)  # v16.60.0+


def main():
	parser = argparse.ArgumentParser(description="Process a single app name.")
	parser.add_argument("app", type=str, help="Name of a single app")
	args = parser.parse_args()

	# Initialize Frappe with an empty site string (exactly how bench build does it)
	frappe.init("")
	apps = [args.app]
	try:
		build_framework_islands = _get_build_framework_islands()
		if build_framework_islands:
			build_framework_islands(True)

		_get_run_after_build_hook()(apps)
	finally:
		frappe.destroy()


if __name__ == "__main__":
	main()
