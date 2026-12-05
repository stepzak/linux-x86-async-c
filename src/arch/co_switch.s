.global co_switch
.text

.type co_switch, @function
co_switch:
    # Save the System V callee-saved GPRs. The return address is already on stack.
    pushq %rbx
    pushq %rbp
    pushq %r12
    pushq %r13
    pushq %r14
    pushq %r15

    movq %rsp, (%rdi)
    movq %rsi, %rsp

    # New stacks are synthesized with this same register/return-address layout.
    popq %r15
    popq %r14
    popq %r13
    popq %r12
    popq %rbp
    popq %rbx

    ret
.size co_switch, .-co_switch

.section .note.GNU-stack,"",@progbits
