# Check if Zig and GCC are installed
check-deps:
	@echo "Checking dependencies..."

	@if command -v zig >/dev/null 2>&1; then \
		echo "✅ Zig installed: $$(zig version)"; \
	else \
		echo "❌ Zig is not installed"; \
		echo "Install from: https://ziglang.org/download/"; \
		exit 1; \
	fi

	@if command -v gcc >/dev/null 2>&1; then \
		echo "✅ GCC installed: $$(gcc --version | head -n 1)"; \
	else \
		echo "❌ GCC is not installed"; \
		exit 1; \
	fi

