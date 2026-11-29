# A process that exits 0 on stdin EOF, the way `tailwindcss --watch` does.
# With the native manager it must stay running.
{
  process.manager.implementation = "native";
  processes.watcher = {
    exec = ''
      if [ -t 0 ]; then
        echo tty > watcher-result
        exit 1
      fi
      if [ ! -p /dev/fd/0 ]; then
        echo not-pipe > watcher-result
        exit 1
      fi
      echo $$ > watcher.pid
      echo running > watcher-result
      if read -r _; then
        echo data > watcher-result
      else
        echo eof > watcher-result
        exit 0
      fi
    '';
    restart.on = "never";
  };
}
