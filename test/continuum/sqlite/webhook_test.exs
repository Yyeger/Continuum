defmodule Continuum.SQLite.WebhookTest do
  use Continuum.Test.SQLiteCase
  use Continuum.Test.WebhookCase, repo: Continuum.Test.SQLiteRepo
end
