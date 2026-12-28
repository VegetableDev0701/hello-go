package cli

import (
	"context"
	"fmt"
	"sort"
	"strings"
)

// globalFlagsWithValue are the global flags that consume the next word, which
// the completion script must skip when looking for the subcommand.
const globalFlagsWithValue = "-endpoints|-token|-timeout|-ca"

func commandNames() []string {
	names := make([]string, 0, len(commands))
	for _, c := range commands {
		names = append(names, c.name)
	}
	sort.Strings(names)
	return names
}

func cmdCompletion(_ context.Context, e *env, args []string) error {
	if len(args) != 1 || args[0] != "bash" {
		return usageErr("only bash is supported: kvctl completion bash")
	}
	fmt.Fprintf(e.out, bashCompletion, strings.Join(commandNames(), " "), globalFlagsWithValue)
	return nil
}

// bashCompletion is a template: the first %s is the list of subcommands, the
// second the pattern of global flags that take a value.
const bashCompletion = `# bash completion for kvctl. Load it with:  source <(kvctl completion bash)
_kvctl_complete() {
    local cur="${COMP_WORDS[COMP_CWORD]}"
    local cmds="%s"
    local i cmd=""
    for ((i = 1; i < COMP_CWORD; i++)); do
        case "${COMP_WORDS[i]}" in
            %s) ((i++)) ;;
            -*) ;;
            *) cmd="${COMP_WORDS[i]}"; break ;;
        esac
    done
    if [[ -z "$cmd" ]]; then
        if [[ "$cur" == -* ]]; then
            COMPREPLY=($(compgen -W "-endpoints -token -timeout -ca -insecure -json" -- "$cur"))
        else
            COMPREPLY=($(compgen -W "$cmds" -- "$cur"))
        fi
        return
    fi
    case "$cmd" in
        members) COMPREPLY=($(compgen -W "list add remove" -- "$cur")) ;;
        completion) COMPREPLY=($(compgen -W "bash" -- "$cur")) ;;
    esac
}
complete -F _kvctl_complete kvctl
`
