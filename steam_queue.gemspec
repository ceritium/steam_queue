require_relative "lib/steam_queue/version"

Gem::Specification.new do |spec|
  spec.name = "steam_queue"
  spec.version = SteamQueue::VERSION
  spec.authors = [ "José Galisteo" ]
  spec.summary = "Transactional, PostgreSQL-only Active Job backend with dynamic concurrency limits"
  spec.homepage = "https://github.com/ceritium/steam_queue"
  spec.license = "MIT"
  spec.required_ruby_version = ">= 3.4"
  spec.files = Dir["{exe,lib}/**/*", "README.md", "LICENSE.txt"]
  spec.bindir = "exe"
  spec.executables = [ "steam_queue" ]

  spec.add_dependency "activejob", ">= 8.1"
  spec.add_dependency "activerecord", ">= 8.1"
  spec.add_dependency "concurrent-ruby", ">= 1.3"
  spec.add_dependency "fugit", ">= 1.11"
  spec.add_dependency "pg", ">= 1.5"
  spec.add_dependency "railties", ">= 8.1"
end
