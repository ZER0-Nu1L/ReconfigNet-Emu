#include "textflag.h"

TEXT ·cpuid(SB), NOSPLIT, $0-24
 MOVL leaf+0(FP), AX
 XORL CX, CX
 CPUID
 MOVL AX, a+8(FP)
 MOVL BX, b+12(FP)
 MOVL CX, c+16(FP)
 MOVL DX, d+20(FP)
 RET

TEXT ·rdtscp(SB), NOSPLIT, $0-12
 RDTSCP
 SHLQ $32, DX
 ORQ DX, AX
 LFENCE
 MOVQ AX, ticks+0(FP)
 MOVL CX, aux+8(FP)
 RET
