	.text
	.intel_syntax noprefix
	.file	"base_arithmetic.cc"
	.section	.rodata.cst16,"aM",@progbits,16
	.p2align	4                               # -- Begin function arithmetic_binary_sse4
.LCPI0_0:
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.text
	.globl	arithmetic_binary_sse4
	.p2align	4, 0x90
	.type	arithmetic_binary_sse4,@function
arithmetic_binary_sse4:                 # @arithmetic_binary_sse4
# %bb.0:
	push	rbp
	mov	rbp, rsp
	and	rsp, -8
                                        # kill: def $esi killed $esi def $rsi
                                        # kill: def $edi killed $edi def $rdi
	cmp	sil, 23
	ja	.LBB0_305
# %bb.1:
	movzx	eax, sil
	mov	esi, 2097153
	bt	rsi, rax
	jb	.LBB0_11
# %bb.2:
	mov	esi, 4194306
	bt	rsi, rax
	jb	.LBB0_114
# %bb.3:
	mov	esi, 8388612
	bt	rsi, rax
	jae	.LBB0_305
# %bb.4:
	cmp	edi, 7
	jg	.LBB0_217
# %bb.5:
	lea	eax, [rdi - 2]
	cmp	eax, 2
	jb	.LBB0_223
# %bb.6:
	lea	eax, [rdi - 4]
	cmp	eax, 2
	jb	.LBB0_239
# %bb.7:
	add	edi, -6
	cmp	edi, 2
	jae	.LBB0_305
# %bb.8:
	test	r9d, r9d
	jle	.LBB0_305
# %bb.9:
	mov	r10d, r9d
	cmp	r9d, 8
	jae	.LBB0_255
# %bb.10:
	xor	esi, esi
.LBB0_264:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB0_266
	.p2align	4, 0x90
.LBB0_265:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rcx + 4*rsi]
	imul	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [r8 + 4*rsi], eax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_265
.LBB0_266:
	cmp	r9, 3
	jb	.LBB0_305
	.p2align	4, 0x90
.LBB0_267:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rcx + 4*rsi]
	imul	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [r8 + 4*rsi], eax
	mov	eax, dword ptr [rcx + 4*rsi + 4]
	imul	eax, dword ptr [rdx + 4*rsi + 4]
	mov	dword ptr [r8 + 4*rsi + 4], eax
	mov	eax, dword ptr [rcx + 4*rsi + 8]
	imul	eax, dword ptr [rdx + 4*rsi + 8]
	mov	dword ptr [r8 + 4*rsi + 8], eax
	mov	eax, dword ptr [rcx + 4*rsi + 12]
	imul	eax, dword ptr [rdx + 4*rsi + 12]
	mov	dword ptr [r8 + 4*rsi + 12], eax
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_267
	jmp	.LBB0_305
.LBB0_11:
	cmp	edi, 7
	jg	.LBB0_18
# %bb.12:
	lea	eax, [rdi - 2]
	cmp	eax, 2
	jb	.LBB0_24
# %bb.13:
	lea	eax, [rdi - 4]
	cmp	eax, 2
	jb	.LBB0_40
# %bb.14:
	add	edi, -6
	cmp	edi, 2
	jae	.LBB0_305
# %bb.15:
	test	r9d, r9d
	jle	.LBB0_305
# %bb.16:
	mov	r10d, r9d
	cmp	r9d, 8
	jae	.LBB0_56
# %bb.17:
	xor	esi, esi
.LBB0_65:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB0_67
	.p2align	4, 0x90
.LBB0_66:                               # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rcx + 4*rsi]
	add	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [r8 + 4*rsi], eax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_66
.LBB0_67:
	cmp	r9, 3
	jb	.LBB0_305
	.p2align	4, 0x90
.LBB0_68:                               # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rcx + 4*rsi]
	add	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [r8 + 4*rsi], eax
	mov	eax, dword ptr [rcx + 4*rsi + 4]
	add	eax, dword ptr [rdx + 4*rsi + 4]
	mov	dword ptr [r8 + 4*rsi + 4], eax
	mov	eax, dword ptr [rcx + 4*rsi + 8]
	add	eax, dword ptr [rdx + 4*rsi + 8]
	mov	dword ptr [r8 + 4*rsi + 8], eax
	mov	eax, dword ptr [rcx + 4*rsi + 12]
	add	eax, dword ptr [rdx + 4*rsi + 12]
	mov	dword ptr [r8 + 4*rsi + 12], eax
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_68
	jmp	.LBB0_305
.LBB0_114:
	cmp	edi, 7
	jg	.LBB0_121
# %bb.115:
	lea	eax, [rdi - 2]
	cmp	eax, 2
	jb	.LBB0_127
# %bb.116:
	lea	eax, [rdi - 4]
	cmp	eax, 2
	jb	.LBB0_143
# %bb.117:
	add	edi, -6
	cmp	edi, 2
	jae	.LBB0_305
# %bb.118:
	test	r9d, r9d
	jle	.LBB0_305
# %bb.119:
	mov	r10d, r9d
	cmp	r9d, 8
	jae	.LBB0_159
# %bb.120:
	xor	esi, esi
.LBB0_168:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB0_170
	.p2align	4, 0x90
.LBB0_169:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 4*rsi]
	sub	eax, dword ptr [rcx + 4*rsi]
	mov	dword ptr [r8 + 4*rsi], eax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_169
.LBB0_170:
	cmp	r9, 3
	jb	.LBB0_305
	.p2align	4, 0x90
.LBB0_171:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 4*rsi]
	sub	eax, dword ptr [rcx + 4*rsi]
	mov	dword ptr [r8 + 4*rsi], eax
	mov	eax, dword ptr [rdx + 4*rsi + 4]
	sub	eax, dword ptr [rcx + 4*rsi + 4]
	mov	dword ptr [r8 + 4*rsi + 4], eax
	mov	eax, dword ptr [rdx + 4*rsi + 8]
	sub	eax, dword ptr [rcx + 4*rsi + 8]
	mov	dword ptr [r8 + 4*rsi + 8], eax
	mov	eax, dword ptr [rdx + 4*rsi + 12]
	sub	eax, dword ptr [rcx + 4*rsi + 12]
	mov	dword ptr [r8 + 4*rsi + 12], eax
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_171
	jmp	.LBB0_305
.LBB0_217:
	lea	eax, [rdi - 8]
	cmp	eax, 2
	jb	.LBB0_268
# %bb.218:
	cmp	edi, 11
	je	.LBB0_276
# %bb.219:
	cmp	edi, 12
	jne	.LBB0_305
# %bb.220:
	test	r9d, r9d
	jle	.LBB0_305
# %bb.221:
	mov	r10d, r9d
	cmp	r9d, 4
	jae	.LBB0_292
# %bb.222:
	xor	esi, esi
.LBB0_301:
	mov	rax, rsi
	not	rax
	add	rax, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB0_303
	.p2align	4, 0x90
.LBB0_302:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm0, qword ptr [rdx + 8*rsi]   # xmm0 = mem[0],zero
	mulsd	xmm0, qword ptr [rcx + 8*rsi]
	movsd	qword ptr [r8 + 8*rsi], xmm0
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_302
.LBB0_303:
	cmp	rax, 3
	jb	.LBB0_305
	.p2align	4, 0x90
.LBB0_304:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm0, qword ptr [rdx + 8*rsi]   # xmm0 = mem[0],zero
	mulsd	xmm0, qword ptr [rcx + 8*rsi]
	movsd	qword ptr [r8 + 8*rsi], xmm0
	movsd	xmm0, qword ptr [rdx + 8*rsi + 8] # xmm0 = mem[0],zero
	mulsd	xmm0, qword ptr [rcx + 8*rsi + 8]
	movsd	qword ptr [r8 + 8*rsi + 8], xmm0
	movsd	xmm0, qword ptr [rdx + 8*rsi + 16] # xmm0 = mem[0],zero
	mulsd	xmm0, qword ptr [rcx + 8*rsi + 16]
	movsd	qword ptr [r8 + 8*rsi + 16], xmm0
	movsd	xmm0, qword ptr [rdx + 8*rsi + 24] # xmm0 = mem[0],zero
	mulsd	xmm0, qword ptr [rcx + 8*rsi + 24]
	movsd	qword ptr [r8 + 8*rsi + 24], xmm0
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_304
	jmp	.LBB0_305
.LBB0_18:
	lea	eax, [rdi - 8]
	cmp	eax, 2
	jb	.LBB0_69
# %bb.19:
	cmp	edi, 11
	je	.LBB0_85
# %bb.20:
	cmp	edi, 12
	jne	.LBB0_305
# %bb.21:
	test	r9d, r9d
	jle	.LBB0_305
# %bb.22:
	mov	r10d, r9d
	cmp	r9d, 4
	jae	.LBB0_101
# %bb.23:
	xor	esi, esi
.LBB0_110:
	mov	rax, rsi
	not	rax
	add	rax, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB0_112
	.p2align	4, 0x90
.LBB0_111:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm0, qword ptr [rdx + 8*rsi]   # xmm0 = mem[0],zero
	addsd	xmm0, qword ptr [rcx + 8*rsi]
	movsd	qword ptr [r8 + 8*rsi], xmm0
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_111
.LBB0_112:
	cmp	rax, 3
	jb	.LBB0_305
	.p2align	4, 0x90
.LBB0_113:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm0, qword ptr [rdx + 8*rsi]   # xmm0 = mem[0],zero
	addsd	xmm0, qword ptr [rcx + 8*rsi]
	movsd	qword ptr [r8 + 8*rsi], xmm0
	movsd	xmm0, qword ptr [rdx + 8*rsi + 8] # xmm0 = mem[0],zero
	addsd	xmm0, qword ptr [rcx + 8*rsi + 8]
	movsd	qword ptr [r8 + 8*rsi + 8], xmm0
	movsd	xmm0, qword ptr [rdx + 8*rsi + 16] # xmm0 = mem[0],zero
	addsd	xmm0, qword ptr [rcx + 8*rsi + 16]
	movsd	qword ptr [r8 + 8*rsi + 16], xmm0
	movsd	xmm0, qword ptr [rdx + 8*rsi + 24] # xmm0 = mem[0],zero
	addsd	xmm0, qword ptr [rcx + 8*rsi + 24]
	movsd	qword ptr [r8 + 8*rsi + 24], xmm0
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_113
	jmp	.LBB0_305
.LBB0_121:
	lea	eax, [rdi - 8]
	cmp	eax, 2
	jb	.LBB0_172
# %bb.122:
	cmp	edi, 11
	je	.LBB0_188
# %bb.123:
	cmp	edi, 12
	jne	.LBB0_305
# %bb.124:
	test	r9d, r9d
	jle	.LBB0_305
# %bb.125:
	mov	r10d, r9d
	cmp	r9d, 4
	jae	.LBB0_204
# %bb.126:
	xor	esi, esi
.LBB0_213:
	mov	rax, rsi
	not	rax
	add	rax, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB0_215
	.p2align	4, 0x90
.LBB0_214:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm0, qword ptr [rdx + 8*rsi]   # xmm0 = mem[0],zero
	subsd	xmm0, qword ptr [rcx + 8*rsi]
	movsd	qword ptr [r8 + 8*rsi], xmm0
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_214
.LBB0_215:
	cmp	rax, 3
	jb	.LBB0_305
	.p2align	4, 0x90
.LBB0_216:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm0, qword ptr [rdx + 8*rsi]   # xmm0 = mem[0],zero
	subsd	xmm0, qword ptr [rcx + 8*rsi]
	movsd	qword ptr [r8 + 8*rsi], xmm0
	movsd	xmm0, qword ptr [rdx + 8*rsi + 8] # xmm0 = mem[0],zero
	subsd	xmm0, qword ptr [rcx + 8*rsi + 8]
	movsd	qword ptr [r8 + 8*rsi + 8], xmm0
	movsd	xmm0, qword ptr [rdx + 8*rsi + 16] # xmm0 = mem[0],zero
	subsd	xmm0, qword ptr [rcx + 8*rsi + 16]
	movsd	qword ptr [r8 + 8*rsi + 16], xmm0
	movsd	xmm0, qword ptr [rdx + 8*rsi + 24] # xmm0 = mem[0],zero
	subsd	xmm0, qword ptr [rcx + 8*rsi + 24]
	movsd	qword ptr [r8 + 8*rsi + 24], xmm0
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_216
	jmp	.LBB0_305
.LBB0_223:
	test	r9d, r9d
	jle	.LBB0_305
# %bb.224:
	mov	r10d, r9d
	cmp	r9d, 32
	jae	.LBB0_226
# %bb.225:
	xor	edi, edi
.LBB0_235:
	mov	r9, rdi
	not	r9
	add	r9, r10
	mov	rsi, r10
	and	rsi, 3
	je	.LBB0_237
	.p2align	4, 0x90
.LBB0_236:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rcx + rdi]
	mul	byte ptr [rdx + rdi]
	mov	byte ptr [r8 + rdi], al
	add	rdi, 1
	add	rsi, -1
	jne	.LBB0_236
.LBB0_237:
	cmp	r9, 3
	jb	.LBB0_305
	.p2align	4, 0x90
.LBB0_238:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rcx + rdi]
	mul	byte ptr [rdx + rdi]
	mov	byte ptr [r8 + rdi], al
	movzx	eax, byte ptr [rcx + rdi + 1]
	mul	byte ptr [rdx + rdi + 1]
	mov	byte ptr [r8 + rdi + 1], al
	movzx	eax, byte ptr [rcx + rdi + 2]
	mul	byte ptr [rdx + rdi + 2]
	mov	byte ptr [r8 + rdi + 2], al
	movzx	eax, byte ptr [rcx + rdi + 3]
	mul	byte ptr [rdx + rdi + 3]
	mov	byte ptr [r8 + rdi + 3], al
	add	rdi, 4
	cmp	r10, rdi
	jne	.LBB0_238
	jmp	.LBB0_305
.LBB0_239:
	test	r9d, r9d
	jle	.LBB0_305
# %bb.240:
	mov	r10d, r9d
	cmp	r9d, 16
	jae	.LBB0_242
# %bb.241:
	xor	esi, esi
.LBB0_251:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB0_253
	.p2align	4, 0x90
.LBB0_252:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rcx + 2*rsi]
	imul	ax, word ptr [rdx + 2*rsi]
	mov	word ptr [r8 + 2*rsi], ax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_252
.LBB0_253:
	cmp	r9, 3
	jb	.LBB0_305
	.p2align	4, 0x90
.LBB0_254:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rcx + 2*rsi]
	imul	ax, word ptr [rdx + 2*rsi]
	mov	word ptr [r8 + 2*rsi], ax
	movzx	eax, word ptr [rcx + 2*rsi + 2]
	imul	ax, word ptr [rdx + 2*rsi + 2]
	mov	word ptr [r8 + 2*rsi + 2], ax
	movzx	eax, word ptr [rcx + 2*rsi + 4]
	imul	ax, word ptr [rdx + 2*rsi + 4]
	mov	word ptr [r8 + 2*rsi + 4], ax
	movzx	eax, word ptr [rcx + 2*rsi + 6]
	imul	ax, word ptr [rdx + 2*rsi + 6]
	mov	word ptr [r8 + 2*rsi + 6], ax
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_254
	jmp	.LBB0_305
.LBB0_24:
	test	r9d, r9d
	jle	.LBB0_305
# %bb.25:
	mov	r10d, r9d
	cmp	r9d, 32
	jae	.LBB0_27
# %bb.26:
	xor	esi, esi
.LBB0_36:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB0_38
	.p2align	4, 0x90
.LBB0_37:                               # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rcx + rsi]
	add	al, byte ptr [rdx + rsi]
	mov	byte ptr [r8 + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_37
.LBB0_38:
	cmp	r9, 3
	jb	.LBB0_305
	.p2align	4, 0x90
.LBB0_39:                               # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rcx + rsi]
	add	al, byte ptr [rdx + rsi]
	mov	byte ptr [r8 + rsi], al
	movzx	eax, byte ptr [rcx + rsi + 1]
	add	al, byte ptr [rdx + rsi + 1]
	mov	byte ptr [r8 + rsi + 1], al
	movzx	eax, byte ptr [rcx + rsi + 2]
	add	al, byte ptr [rdx + rsi + 2]
	mov	byte ptr [r8 + rsi + 2], al
	movzx	eax, byte ptr [rcx + rsi + 3]
	add	al, byte ptr [rdx + rsi + 3]
	mov	byte ptr [r8 + rsi + 3], al
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_39
	jmp	.LBB0_305
.LBB0_40:
	test	r9d, r9d
	jle	.LBB0_305
# %bb.41:
	mov	r10d, r9d
	cmp	r9d, 16
	jae	.LBB0_43
# %bb.42:
	xor	esi, esi
.LBB0_52:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB0_54
	.p2align	4, 0x90
.LBB0_53:                               # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rcx + 2*rsi]
	add	ax, word ptr [rdx + 2*rsi]
	mov	word ptr [r8 + 2*rsi], ax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_53
.LBB0_54:
	cmp	r9, 3
	jb	.LBB0_305
	.p2align	4, 0x90
.LBB0_55:                               # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rcx + 2*rsi]
	add	ax, word ptr [rdx + 2*rsi]
	mov	word ptr [r8 + 2*rsi], ax
	movzx	eax, word ptr [rcx + 2*rsi + 2]
	add	ax, word ptr [rdx + 2*rsi + 2]
	mov	word ptr [r8 + 2*rsi + 2], ax
	movzx	eax, word ptr [rcx + 2*rsi + 4]
	add	ax, word ptr [rdx + 2*rsi + 4]
	mov	word ptr [r8 + 2*rsi + 4], ax
	movzx	eax, word ptr [rcx + 2*rsi + 6]
	add	ax, word ptr [rdx + 2*rsi + 6]
	mov	word ptr [r8 + 2*rsi + 6], ax
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_55
	jmp	.LBB0_305
.LBB0_127:
	test	r9d, r9d
	jle	.LBB0_305
# %bb.128:
	mov	r10d, r9d
	cmp	r9d, 32
	jae	.LBB0_130
# %bb.129:
	xor	esi, esi
.LBB0_139:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB0_141
	.p2align	4, 0x90
.LBB0_140:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	sub	al, byte ptr [rcx + rsi]
	mov	byte ptr [r8 + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_140
.LBB0_141:
	cmp	r9, 3
	jb	.LBB0_305
	.p2align	4, 0x90
.LBB0_142:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	sub	al, byte ptr [rcx + rsi]
	mov	byte ptr [r8 + rsi], al
	movzx	eax, byte ptr [rdx + rsi + 1]
	sub	al, byte ptr [rcx + rsi + 1]
	mov	byte ptr [r8 + rsi + 1], al
	movzx	eax, byte ptr [rdx + rsi + 2]
	sub	al, byte ptr [rcx + rsi + 2]
	mov	byte ptr [r8 + rsi + 2], al
	movzx	eax, byte ptr [rdx + rsi + 3]
	sub	al, byte ptr [rcx + rsi + 3]
	mov	byte ptr [r8 + rsi + 3], al
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_142
	jmp	.LBB0_305
.LBB0_143:
	test	r9d, r9d
	jle	.LBB0_305
# %bb.144:
	mov	r10d, r9d
	cmp	r9d, 16
	jae	.LBB0_146
# %bb.145:
	xor	esi, esi
.LBB0_155:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB0_157
	.p2align	4, 0x90
.LBB0_156:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 2*rsi]
	sub	ax, word ptr [rcx + 2*rsi]
	mov	word ptr [r8 + 2*rsi], ax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_156
.LBB0_157:
	cmp	r9, 3
	jb	.LBB0_305
	.p2align	4, 0x90
.LBB0_158:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 2*rsi]
	sub	ax, word ptr [rcx + 2*rsi]
	mov	word ptr [r8 + 2*rsi], ax
	movzx	eax, word ptr [rdx + 2*rsi + 2]
	sub	ax, word ptr [rcx + 2*rsi + 2]
	mov	word ptr [r8 + 2*rsi + 2], ax
	movzx	eax, word ptr [rdx + 2*rsi + 4]
	sub	ax, word ptr [rcx + 2*rsi + 4]
	mov	word ptr [r8 + 2*rsi + 4], ax
	movzx	eax, word ptr [rdx + 2*rsi + 6]
	sub	ax, word ptr [rcx + 2*rsi + 6]
	mov	word ptr [r8 + 2*rsi + 6], ax
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_158
	jmp	.LBB0_305
.LBB0_268:
	test	r9d, r9d
	jle	.LBB0_305
# %bb.269:
	mov	esi, r9d
	lea	rdi, [rsi - 1]
	mov	r9d, esi
	and	r9d, 3
	cmp	rdi, 3
	jae	.LBB0_271
# %bb.270:
	xor	edi, edi
	jmp	.LBB0_273
.LBB0_69:
	test	r9d, r9d
	jle	.LBB0_305
# %bb.70:
	mov	r10d, r9d
	cmp	r9d, 4
	jae	.LBB0_72
# %bb.71:
	xor	esi, esi
.LBB0_81:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB0_83
	.p2align	4, 0x90
.LBB0_82:                               # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rcx + 8*rsi]
	add	rax, qword ptr [rdx + 8*rsi]
	mov	qword ptr [r8 + 8*rsi], rax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_82
.LBB0_83:
	cmp	r9, 3
	jb	.LBB0_305
	.p2align	4, 0x90
.LBB0_84:                               # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rcx + 8*rsi]
	add	rax, qword ptr [rdx + 8*rsi]
	mov	qword ptr [r8 + 8*rsi], rax
	mov	rax, qword ptr [rcx + 8*rsi + 8]
	add	rax, qword ptr [rdx + 8*rsi + 8]
	mov	qword ptr [r8 + 8*rsi + 8], rax
	mov	rax, qword ptr [rcx + 8*rsi + 16]
	add	rax, qword ptr [rdx + 8*rsi + 16]
	mov	qword ptr [r8 + 8*rsi + 16], rax
	mov	rax, qword ptr [rcx + 8*rsi + 24]
	add	rax, qword ptr [rdx + 8*rsi + 24]
	mov	qword ptr [r8 + 8*rsi + 24], rax
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_84
	jmp	.LBB0_305
.LBB0_172:
	test	r9d, r9d
	jle	.LBB0_305
# %bb.173:
	mov	r10d, r9d
	cmp	r9d, 4
	jae	.LBB0_175
# %bb.174:
	xor	esi, esi
.LBB0_184:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB0_186
	.p2align	4, 0x90
.LBB0_185:                              # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rdx + 8*rsi]
	sub	rax, qword ptr [rcx + 8*rsi]
	mov	qword ptr [r8 + 8*rsi], rax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_185
.LBB0_186:
	cmp	r9, 3
	jb	.LBB0_305
	.p2align	4, 0x90
.LBB0_187:                              # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rdx + 8*rsi]
	sub	rax, qword ptr [rcx + 8*rsi]
	mov	qword ptr [r8 + 8*rsi], rax
	mov	rax, qword ptr [rdx + 8*rsi + 8]
	sub	rax, qword ptr [rcx + 8*rsi + 8]
	mov	qword ptr [r8 + 8*rsi + 8], rax
	mov	rax, qword ptr [rdx + 8*rsi + 16]
	sub	rax, qword ptr [rcx + 8*rsi + 16]
	mov	qword ptr [r8 + 8*rsi + 16], rax
	mov	rax, qword ptr [rdx + 8*rsi + 24]
	sub	rax, qword ptr [rcx + 8*rsi + 24]
	mov	qword ptr [r8 + 8*rsi + 24], rax
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_187
	jmp	.LBB0_305
.LBB0_276:
	test	r9d, r9d
	jle	.LBB0_305
# %bb.277:
	mov	r10d, r9d
	cmp	r9d, 8
	jae	.LBB0_279
# %bb.278:
	xor	esi, esi
.LBB0_288:
	mov	rax, rsi
	not	rax
	add	rax, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB0_290
	.p2align	4, 0x90
.LBB0_289:                              # =>This Inner Loop Header: Depth=1
	movss	xmm0, dword ptr [rdx + 4*rsi]   # xmm0 = mem[0],zero,zero,zero
	mulss	xmm0, dword ptr [rcx + 4*rsi]
	movss	dword ptr [r8 + 4*rsi], xmm0
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_289
.LBB0_290:
	cmp	rax, 3
	jb	.LBB0_305
	.p2align	4, 0x90
.LBB0_291:                              # =>This Inner Loop Header: Depth=1
	movss	xmm0, dword ptr [rdx + 4*rsi]   # xmm0 = mem[0],zero,zero,zero
	mulss	xmm0, dword ptr [rcx + 4*rsi]
	movss	dword ptr [r8 + 4*rsi], xmm0
	movss	xmm0, dword ptr [rdx + 4*rsi + 4] # xmm0 = mem[0],zero,zero,zero
	mulss	xmm0, dword ptr [rcx + 4*rsi + 4]
	movss	dword ptr [r8 + 4*rsi + 4], xmm0
	movss	xmm0, dword ptr [rdx + 4*rsi + 8] # xmm0 = mem[0],zero,zero,zero
	mulss	xmm0, dword ptr [rcx + 4*rsi + 8]
	movss	dword ptr [r8 + 4*rsi + 8], xmm0
	movss	xmm0, dword ptr [rdx + 4*rsi + 12] # xmm0 = mem[0],zero,zero,zero
	mulss	xmm0, dword ptr [rcx + 4*rsi + 12]
	movss	dword ptr [r8 + 4*rsi + 12], xmm0
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_291
	jmp	.LBB0_305
.LBB0_85:
	test	r9d, r9d
	jle	.LBB0_305
# %bb.86:
	mov	r10d, r9d
	cmp	r9d, 8
	jae	.LBB0_88
# %bb.87:
	xor	esi, esi
.LBB0_97:
	mov	rax, rsi
	not	rax
	add	rax, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB0_99
	.p2align	4, 0x90
.LBB0_98:                               # =>This Inner Loop Header: Depth=1
	movss	xmm0, dword ptr [rdx + 4*rsi]   # xmm0 = mem[0],zero,zero,zero
	addss	xmm0, dword ptr [rcx + 4*rsi]
	movss	dword ptr [r8 + 4*rsi], xmm0
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_98
.LBB0_99:
	cmp	rax, 3
	jb	.LBB0_305
	.p2align	4, 0x90
.LBB0_100:                              # =>This Inner Loop Header: Depth=1
	movss	xmm0, dword ptr [rdx + 4*rsi]   # xmm0 = mem[0],zero,zero,zero
	addss	xmm0, dword ptr [rcx + 4*rsi]
	movss	dword ptr [r8 + 4*rsi], xmm0
	movss	xmm0, dword ptr [rdx + 4*rsi + 4] # xmm0 = mem[0],zero,zero,zero
	addss	xmm0, dword ptr [rcx + 4*rsi + 4]
	movss	dword ptr [r8 + 4*rsi + 4], xmm0
	movss	xmm0, dword ptr [rdx + 4*rsi + 8] # xmm0 = mem[0],zero,zero,zero
	addss	xmm0, dword ptr [rcx + 4*rsi + 8]
	movss	dword ptr [r8 + 4*rsi + 8], xmm0
	movss	xmm0, dword ptr [rdx + 4*rsi + 12] # xmm0 = mem[0],zero,zero,zero
	addss	xmm0, dword ptr [rcx + 4*rsi + 12]
	movss	dword ptr [r8 + 4*rsi + 12], xmm0
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_100
	jmp	.LBB0_305
.LBB0_188:
	test	r9d, r9d
	jle	.LBB0_305
# %bb.189:
	mov	r10d, r9d
	cmp	r9d, 8
	jae	.LBB0_191
# %bb.190:
	xor	esi, esi
.LBB0_200:
	mov	rax, rsi
	not	rax
	add	rax, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB0_202
	.p2align	4, 0x90
.LBB0_201:                              # =>This Inner Loop Header: Depth=1
	movss	xmm0, dword ptr [rdx + 4*rsi]   # xmm0 = mem[0],zero,zero,zero
	subss	xmm0, dword ptr [rcx + 4*rsi]
	movss	dword ptr [r8 + 4*rsi], xmm0
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_201
.LBB0_202:
	cmp	rax, 3
	jb	.LBB0_305
	.p2align	4, 0x90
.LBB0_203:                              # =>This Inner Loop Header: Depth=1
	movss	xmm0, dword ptr [rdx + 4*rsi]   # xmm0 = mem[0],zero,zero,zero
	subss	xmm0, dword ptr [rcx + 4*rsi]
	movss	dword ptr [r8 + 4*rsi], xmm0
	movss	xmm0, dword ptr [rdx + 4*rsi + 4] # xmm0 = mem[0],zero,zero,zero
	subss	xmm0, dword ptr [rcx + 4*rsi + 4]
	movss	dword ptr [r8 + 4*rsi + 4], xmm0
	movss	xmm0, dword ptr [rdx + 4*rsi + 8] # xmm0 = mem[0],zero,zero,zero
	subss	xmm0, dword ptr [rcx + 4*rsi + 8]
	movss	dword ptr [r8 + 4*rsi + 8], xmm0
	movss	xmm0, dword ptr [rdx + 4*rsi + 12] # xmm0 = mem[0],zero,zero,zero
	subss	xmm0, dword ptr [rcx + 4*rsi + 12]
	movss	dword ptr [r8 + 4*rsi + 12], xmm0
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB0_203
	jmp	.LBB0_305
.LBB0_255:
	lea	rsi, [r8 + 4*r10]
	lea	rax, [rdx + 4*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 4*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_264
# %bb.256:
	and	al, dil
	jne	.LBB0_264
# %bb.257:
	mov	esi, r10d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r9, rax
	shr	r9, 3
	add	r9, 1
	test	rax, rax
	je	.LBB0_258
# %bb.259:
	mov	rax, r9
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_260:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm0, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	movdqu	xmm2, xmmword ptr [rcx + 4*rdi]
	pmulld	xmm2, xmm0
	movdqu	xmm0, xmmword ptr [rcx + 4*rdi + 16]
	pmulld	xmm0, xmm1
	movdqu	xmmword ptr [r8 + 4*rdi], xmm2
	movdqu	xmmword ptr [r8 + 4*rdi + 16], xmm0
	movdqu	xmm0, xmmword ptr [rdx + 4*rdi + 32]
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 48]
	movdqu	xmm2, xmmword ptr [rcx + 4*rdi + 32]
	pmulld	xmm2, xmm0
	movdqu	xmm0, xmmword ptr [rcx + 4*rdi + 48]
	pmulld	xmm0, xmm1
	movdqu	xmmword ptr [r8 + 4*rdi + 32], xmm2
	movdqu	xmmword ptr [r8 + 4*rdi + 48], xmm0
	add	rdi, 16
	add	rax, 2
	jne	.LBB0_260
	jmp	.LBB0_261
.LBB0_56:
	lea	rsi, [r8 + 4*r10]
	lea	rax, [rdx + 4*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 4*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_65
# %bb.57:
	and	al, dil
	jne	.LBB0_65
# %bb.58:
	mov	esi, r10d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r9, rax
	shr	r9, 3
	add	r9, 1
	test	rax, rax
	je	.LBB0_59
# %bb.60:
	mov	rax, r9
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_61:                               # =>This Inner Loop Header: Depth=1
	movdqu	xmm0, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	movdqu	xmm2, xmmword ptr [rcx + 4*rdi]
	paddd	xmm2, xmm0
	movdqu	xmm0, xmmword ptr [rcx + 4*rdi + 16]
	paddd	xmm0, xmm1
	movdqu	xmmword ptr [r8 + 4*rdi], xmm2
	movdqu	xmmword ptr [r8 + 4*rdi + 16], xmm0
	movdqu	xmm0, xmmword ptr [rdx + 4*rdi + 32]
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 48]
	movdqu	xmm2, xmmword ptr [rcx + 4*rdi + 32]
	paddd	xmm2, xmm0
	movdqu	xmm0, xmmword ptr [rcx + 4*rdi + 48]
	paddd	xmm0, xmm1
	movdqu	xmmword ptr [r8 + 4*rdi + 32], xmm2
	movdqu	xmmword ptr [r8 + 4*rdi + 48], xmm0
	add	rdi, 16
	add	rax, 2
	jne	.LBB0_61
	jmp	.LBB0_62
.LBB0_159:
	lea	rsi, [r8 + 4*r10]
	lea	rax, [rdx + 4*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 4*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_168
# %bb.160:
	and	al, dil
	jne	.LBB0_168
# %bb.161:
	mov	esi, r10d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r9, rax
	shr	r9, 3
	add	r9, 1
	test	rax, rax
	je	.LBB0_162
# %bb.163:
	mov	rax, r9
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_164:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm0, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	movdqu	xmm2, xmmword ptr [rcx + 4*rdi]
	psubd	xmm0, xmm2
	movdqu	xmm2, xmmword ptr [rcx + 4*rdi + 16]
	psubd	xmm1, xmm2
	movdqu	xmmword ptr [r8 + 4*rdi], xmm0
	movdqu	xmmword ptr [r8 + 4*rdi + 16], xmm1
	movdqu	xmm0, xmmword ptr [rdx + 4*rdi + 32]
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 48]
	movdqu	xmm2, xmmword ptr [rcx + 4*rdi + 32]
	psubd	xmm0, xmm2
	movdqu	xmm2, xmmword ptr [rcx + 4*rdi + 48]
	psubd	xmm1, xmm2
	movdqu	xmmword ptr [r8 + 4*rdi + 32], xmm0
	movdqu	xmmword ptr [r8 + 4*rdi + 48], xmm1
	add	rdi, 16
	add	rax, 2
	jne	.LBB0_164
	jmp	.LBB0_165
.LBB0_226:
	lea	rsi, [r8 + r10]
	lea	rax, [rdx + r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	sil
	xor	edi, edi
	test	r9b, r11b
	jne	.LBB0_235
# %bb.227:
	and	al, sil
	jne	.LBB0_235
# %bb.228:
	mov	edi, r10d
	and	edi, -32
	lea	rax, [rdi - 32]
	mov	r9, rax
	shr	r9, 5
	add	r9, 1
	test	rax, rax
	je	.LBB0_229
# %bb.230:
	mov	rsi, r9
	and	rsi, -2
	neg	rsi
	xor	eax, eax
	movdqa	xmm0, xmmword ptr [rip + .LCPI0_0] # xmm0 = [255,255,255,255,255,255,255,255]
.LBB0_231:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rdx + rax]
	movdqu	xmm2, xmmword ptr [rdx + rax + 16]
	movdqu	xmm3, xmmword ptr [rcx + rax]
	movdqu	xmm4, xmmword ptr [rcx + rax + 16]
	pmovzxbw	xmm5, xmm1                      # xmm5 = xmm1[0],zero,xmm1[1],zero,xmm1[2],zero,xmm1[3],zero,xmm1[4],zero,xmm1[5],zero,xmm1[6],zero,xmm1[7],zero
	punpckhbw	xmm1, xmm1              # xmm1 = xmm1[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	pmovzxbw	xmm6, xmm3                      # xmm6 = xmm3[0],zero,xmm3[1],zero,xmm3[2],zero,xmm3[3],zero,xmm3[4],zero,xmm3[5],zero,xmm3[6],zero,xmm3[7],zero
	punpckhbw	xmm3, xmm3              # xmm3 = xmm3[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	pmullw	xmm3, xmm1
	pand	xmm3, xmm0
	pmullw	xmm6, xmm5
	pand	xmm6, xmm0
	packuswb	xmm6, xmm3
	pmovzxbw	xmm1, xmm2                      # xmm1 = xmm2[0],zero,xmm2[1],zero,xmm2[2],zero,xmm2[3],zero,xmm2[4],zero,xmm2[5],zero,xmm2[6],zero,xmm2[7],zero
	punpckhbw	xmm2, xmm2              # xmm2 = xmm2[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	pmovzxbw	xmm3, xmm4                      # xmm3 = xmm4[0],zero,xmm4[1],zero,xmm4[2],zero,xmm4[3],zero,xmm4[4],zero,xmm4[5],zero,xmm4[6],zero,xmm4[7],zero
	punpckhbw	xmm4, xmm4              # xmm4 = xmm4[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	pmullw	xmm4, xmm2
	pand	xmm4, xmm0
	pmullw	xmm3, xmm1
	pand	xmm3, xmm0
	packuswb	xmm3, xmm4
	movdqu	xmmword ptr [r8 + rax], xmm6
	movdqu	xmmword ptr [r8 + rax + 16], xmm3
	movdqu	xmm1, xmmword ptr [rdx + rax + 32]
	movdqu	xmm2, xmmword ptr [rdx + rax + 48]
	movdqu	xmm3, xmmword ptr [rcx + rax + 32]
	movdqu	xmm4, xmmword ptr [rcx + rax + 48]
	pmovzxbw	xmm5, xmm1                      # xmm5 = xmm1[0],zero,xmm1[1],zero,xmm1[2],zero,xmm1[3],zero,xmm1[4],zero,xmm1[5],zero,xmm1[6],zero,xmm1[7],zero
	punpckhbw	xmm1, xmm1              # xmm1 = xmm1[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	pmovzxbw	xmm6, xmm3                      # xmm6 = xmm3[0],zero,xmm3[1],zero,xmm3[2],zero,xmm3[3],zero,xmm3[4],zero,xmm3[5],zero,xmm3[6],zero,xmm3[7],zero
	punpckhbw	xmm3, xmm3              # xmm3 = xmm3[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	pmullw	xmm3, xmm1
	pand	xmm3, xmm0
	pmullw	xmm6, xmm5
	pand	xmm6, xmm0
	packuswb	xmm6, xmm3
	pmovzxbw	xmm1, xmm2                      # xmm1 = xmm2[0],zero,xmm2[1],zero,xmm2[2],zero,xmm2[3],zero,xmm2[4],zero,xmm2[5],zero,xmm2[6],zero,xmm2[7],zero
	punpckhbw	xmm2, xmm2              # xmm2 = xmm2[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	pmovzxbw	xmm3, xmm4                      # xmm3 = xmm4[0],zero,xmm4[1],zero,xmm4[2],zero,xmm4[3],zero,xmm4[4],zero,xmm4[5],zero,xmm4[6],zero,xmm4[7],zero
	punpckhbw	xmm4, xmm4              # xmm4 = xmm4[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	pmullw	xmm4, xmm2
	pand	xmm4, xmm0
	pmullw	xmm3, xmm1
	pand	xmm3, xmm0
	packuswb	xmm3, xmm4
	movdqu	xmmword ptr [r8 + rax + 32], xmm6
	movdqu	xmmword ptr [r8 + rax + 48], xmm3
	add	rax, 64
	add	rsi, 2
	jne	.LBB0_231
	jmp	.LBB0_232
.LBB0_242:
	lea	rsi, [r8 + 2*r10]
	lea	rax, [rdx + 2*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 2*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_251
# %bb.243:
	and	al, dil
	jne	.LBB0_251
# %bb.244:
	mov	esi, r10d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r9, rax
	shr	r9, 4
	add	r9, 1
	test	rax, rax
	je	.LBB0_245
# %bb.246:
	mov	rax, r9
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_247:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm0, xmmword ptr [rdx + 2*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi + 16]
	movdqu	xmm2, xmmword ptr [rcx + 2*rdi]
	pmullw	xmm2, xmm0
	movdqu	xmm0, xmmword ptr [rcx + 2*rdi + 16]
	pmullw	xmm0, xmm1
	movdqu	xmmword ptr [r8 + 2*rdi], xmm2
	movdqu	xmmword ptr [r8 + 2*rdi + 16], xmm0
	movdqu	xmm0, xmmword ptr [rdx + 2*rdi + 32]
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi + 48]
	movdqu	xmm2, xmmword ptr [rcx + 2*rdi + 32]
	pmullw	xmm2, xmm0
	movdqu	xmm0, xmmword ptr [rcx + 2*rdi + 48]
	pmullw	xmm0, xmm1
	movdqu	xmmword ptr [r8 + 2*rdi + 32], xmm2
	movdqu	xmmword ptr [r8 + 2*rdi + 48], xmm0
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_247
	jmp	.LBB0_248
.LBB0_27:
	lea	rsi, [r8 + r10]
	lea	rax, [rdx + r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_36
# %bb.28:
	and	al, dil
	jne	.LBB0_36
# %bb.29:
	mov	esi, r10d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r9, rax
	shr	r9, 5
	add	r9, 1
	test	rax, rax
	je	.LBB0_30
# %bb.31:
	mov	rax, r9
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_32:                               # =>This Inner Loop Header: Depth=1
	movdqu	xmm0, xmmword ptr [rdx + rdi]
	movdqu	xmm1, xmmword ptr [rdx + rdi + 16]
	movdqu	xmm2, xmmword ptr [rcx + rdi]
	paddb	xmm2, xmm0
	movdqu	xmm0, xmmword ptr [rcx + rdi + 16]
	paddb	xmm0, xmm1
	movdqu	xmmword ptr [r8 + rdi], xmm2
	movdqu	xmmword ptr [r8 + rdi + 16], xmm0
	movdqu	xmm0, xmmword ptr [rdx + rdi + 32]
	movdqu	xmm1, xmmword ptr [rdx + rdi + 48]
	movdqu	xmm2, xmmword ptr [rcx + rdi + 32]
	paddb	xmm2, xmm0
	movdqu	xmm0, xmmword ptr [rcx + rdi + 48]
	paddb	xmm0, xmm1
	movdqu	xmmword ptr [r8 + rdi + 32], xmm2
	movdqu	xmmword ptr [r8 + rdi + 48], xmm0
	add	rdi, 64
	add	rax, 2
	jne	.LBB0_32
	jmp	.LBB0_33
.LBB0_43:
	lea	rsi, [r8 + 2*r10]
	lea	rax, [rdx + 2*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 2*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_52
# %bb.44:
	and	al, dil
	jne	.LBB0_52
# %bb.45:
	mov	esi, r10d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r9, rax
	shr	r9, 4
	add	r9, 1
	test	rax, rax
	je	.LBB0_46
# %bb.47:
	mov	rax, r9
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_48:                               # =>This Inner Loop Header: Depth=1
	movdqu	xmm0, xmmword ptr [rdx + 2*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi + 16]
	movdqu	xmm2, xmmword ptr [rcx + 2*rdi]
	paddw	xmm2, xmm0
	movdqu	xmm0, xmmword ptr [rcx + 2*rdi + 16]
	paddw	xmm0, xmm1
	movdqu	xmmword ptr [r8 + 2*rdi], xmm2
	movdqu	xmmword ptr [r8 + 2*rdi + 16], xmm0
	movdqu	xmm0, xmmword ptr [rdx + 2*rdi + 32]
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi + 48]
	movdqu	xmm2, xmmword ptr [rcx + 2*rdi + 32]
	paddw	xmm2, xmm0
	movdqu	xmm0, xmmword ptr [rcx + 2*rdi + 48]
	paddw	xmm0, xmm1
	movdqu	xmmword ptr [r8 + 2*rdi + 32], xmm2
	movdqu	xmmword ptr [r8 + 2*rdi + 48], xmm0
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_48
	jmp	.LBB0_49
.LBB0_130:
	lea	rsi, [r8 + r10]
	lea	rax, [rdx + r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_139
# %bb.131:
	and	al, dil
	jne	.LBB0_139
# %bb.132:
	mov	esi, r10d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r9, rax
	shr	r9, 5
	add	r9, 1
	test	rax, rax
	je	.LBB0_133
# %bb.134:
	mov	rax, r9
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_135:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm0, xmmword ptr [rdx + rdi]
	movdqu	xmm1, xmmword ptr [rdx + rdi + 16]
	movdqu	xmm2, xmmword ptr [rcx + rdi]
	psubb	xmm0, xmm2
	movdqu	xmm2, xmmword ptr [rcx + rdi + 16]
	psubb	xmm1, xmm2
	movdqu	xmmword ptr [r8 + rdi], xmm0
	movdqu	xmmword ptr [r8 + rdi + 16], xmm1
	movdqu	xmm0, xmmword ptr [rdx + rdi + 32]
	movdqu	xmm1, xmmword ptr [rdx + rdi + 48]
	movdqu	xmm2, xmmword ptr [rcx + rdi + 32]
	psubb	xmm0, xmm2
	movdqu	xmm2, xmmword ptr [rcx + rdi + 48]
	psubb	xmm1, xmm2
	movdqu	xmmword ptr [r8 + rdi + 32], xmm0
	movdqu	xmmword ptr [r8 + rdi + 48], xmm1
	add	rdi, 64
	add	rax, 2
	jne	.LBB0_135
	jmp	.LBB0_136
.LBB0_146:
	lea	rsi, [r8 + 2*r10]
	lea	rax, [rdx + 2*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 2*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_155
# %bb.147:
	and	al, dil
	jne	.LBB0_155
# %bb.148:
	mov	esi, r10d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r9, rax
	shr	r9, 4
	add	r9, 1
	test	rax, rax
	je	.LBB0_149
# %bb.150:
	mov	rax, r9
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_151:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm0, xmmword ptr [rdx + 2*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi + 16]
	movdqu	xmm2, xmmword ptr [rcx + 2*rdi]
	psubw	xmm0, xmm2
	movdqu	xmm2, xmmword ptr [rcx + 2*rdi + 16]
	psubw	xmm1, xmm2
	movdqu	xmmword ptr [r8 + 2*rdi], xmm0
	movdqu	xmmword ptr [r8 + 2*rdi + 16], xmm1
	movdqu	xmm0, xmmword ptr [rdx + 2*rdi + 32]
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi + 48]
	movdqu	xmm2, xmmword ptr [rcx + 2*rdi + 32]
	psubw	xmm0, xmm2
	movdqu	xmm2, xmmword ptr [rcx + 2*rdi + 48]
	psubw	xmm1, xmm2
	movdqu	xmmword ptr [r8 + 2*rdi + 32], xmm0
	movdqu	xmmword ptr [r8 + 2*rdi + 48], xmm1
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_151
	jmp	.LBB0_152
.LBB0_271:
	and	esi, -4
	xor	edi, edi
	.p2align	4, 0x90
.LBB0_272:                              # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rcx + 8*rdi]
	imul	rax, qword ptr [rdx + 8*rdi]
	mov	qword ptr [r8 + 8*rdi], rax
	mov	rax, qword ptr [rcx + 8*rdi + 8]
	imul	rax, qword ptr [rdx + 8*rdi + 8]
	mov	qword ptr [r8 + 8*rdi + 8], rax
	mov	rax, qword ptr [rcx + 8*rdi + 16]
	imul	rax, qword ptr [rdx + 8*rdi + 16]
	mov	qword ptr [r8 + 8*rdi + 16], rax
	mov	rax, qword ptr [rcx + 8*rdi + 24]
	imul	rax, qword ptr [rdx + 8*rdi + 24]
	mov	qword ptr [r8 + 8*rdi + 24], rax
	add	rdi, 4
	cmp	rsi, rdi
	jne	.LBB0_272
.LBB0_273:
	test	r9, r9
	je	.LBB0_305
# %bb.274:
	lea	rsi, [r8 + 8*rdi]
	lea	rcx, [rcx + 8*rdi]
	lea	rdx, [rdx + 8*rdi]
	xor	edi, edi
	.p2align	4, 0x90
.LBB0_275:                              # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rcx + 8*rdi]
	imul	rax, qword ptr [rdx + 8*rdi]
	mov	qword ptr [rsi + 8*rdi], rax
	add	rdi, 1
	cmp	r9, rdi
	jne	.LBB0_275
.LBB0_305:
	mov	rsp, rbp
	pop	rbp
	ret
.LBB0_72:
	lea	rsi, [r8 + 8*r10]
	lea	rax, [rdx + 8*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 8*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_81
# %bb.73:
	and	al, dil
	jne	.LBB0_81
# %bb.74:
	mov	esi, r10d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r9, rax
	shr	r9, 2
	add	r9, 1
	test	rax, rax
	je	.LBB0_75
# %bb.76:
	mov	rax, r9
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_77:                               # =>This Inner Loop Header: Depth=1
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	movdqu	xmm2, xmmword ptr [rcx + 8*rdi]
	paddq	xmm2, xmm0
	movdqu	xmm0, xmmword ptr [rcx + 8*rdi + 16]
	paddq	xmm0, xmm1
	movdqu	xmmword ptr [r8 + 8*rdi], xmm2
	movdqu	xmmword ptr [r8 + 8*rdi + 16], xmm0
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi + 32]
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 48]
	movdqu	xmm2, xmmword ptr [rcx + 8*rdi + 32]
	paddq	xmm2, xmm0
	movdqu	xmm0, xmmword ptr [rcx + 8*rdi + 48]
	paddq	xmm0, xmm1
	movdqu	xmmword ptr [r8 + 8*rdi + 32], xmm2
	movdqu	xmmword ptr [r8 + 8*rdi + 48], xmm0
	add	rdi, 8
	add	rax, 2
	jne	.LBB0_77
	jmp	.LBB0_78
.LBB0_175:
	lea	rsi, [r8 + 8*r10]
	lea	rax, [rdx + 8*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 8*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_184
# %bb.176:
	and	al, dil
	jne	.LBB0_184
# %bb.177:
	mov	esi, r10d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r9, rax
	shr	r9, 2
	add	r9, 1
	test	rax, rax
	je	.LBB0_178
# %bb.179:
	mov	rax, r9
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_180:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	movdqu	xmm2, xmmword ptr [rcx + 8*rdi]
	psubq	xmm0, xmm2
	movdqu	xmm2, xmmword ptr [rcx + 8*rdi + 16]
	psubq	xmm1, xmm2
	movdqu	xmmword ptr [r8 + 8*rdi], xmm0
	movdqu	xmmword ptr [r8 + 8*rdi + 16], xmm1
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi + 32]
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 48]
	movdqu	xmm2, xmmword ptr [rcx + 8*rdi + 32]
	psubq	xmm0, xmm2
	movdqu	xmm2, xmmword ptr [rcx + 8*rdi + 48]
	psubq	xmm1, xmm2
	movdqu	xmmword ptr [r8 + 8*rdi + 32], xmm0
	movdqu	xmmword ptr [r8 + 8*rdi + 48], xmm1
	add	rdi, 8
	add	rax, 2
	jne	.LBB0_180
	jmp	.LBB0_181
.LBB0_292:
	lea	rsi, [r8 + 8*r10]
	lea	rax, [rdx + 8*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 8*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_301
# %bb.293:
	and	al, dil
	jne	.LBB0_301
# %bb.294:
	mov	esi, r10d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r9, rax
	shr	r9, 2
	add	r9, 1
	test	rax, rax
	je	.LBB0_295
# %bb.296:
	mov	rax, r9
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_297:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm0, xmmword ptr [rdx + 8*rdi]
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	movupd	xmm2, xmmword ptr [rcx + 8*rdi]
	mulpd	xmm2, xmm0
	movupd	xmm0, xmmword ptr [rcx + 8*rdi + 16]
	mulpd	xmm0, xmm1
	movupd	xmmword ptr [r8 + 8*rdi], xmm2
	movupd	xmmword ptr [r8 + 8*rdi + 16], xmm0
	movupd	xmm0, xmmword ptr [rdx + 8*rdi + 32]
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 48]
	movupd	xmm2, xmmword ptr [rcx + 8*rdi + 32]
	mulpd	xmm2, xmm0
	movupd	xmm0, xmmword ptr [rcx + 8*rdi + 48]
	mulpd	xmm0, xmm1
	movupd	xmmword ptr [r8 + 8*rdi + 32], xmm2
	movupd	xmmword ptr [r8 + 8*rdi + 48], xmm0
	add	rdi, 8
	add	rax, 2
	jne	.LBB0_297
	jmp	.LBB0_298
.LBB0_101:
	lea	rsi, [r8 + 8*r10]
	lea	rax, [rdx + 8*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 8*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_110
# %bb.102:
	and	al, dil
	jne	.LBB0_110
# %bb.103:
	mov	esi, r10d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r9, rax
	shr	r9, 2
	add	r9, 1
	test	rax, rax
	je	.LBB0_104
# %bb.105:
	mov	rax, r9
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_106:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm0, xmmword ptr [rdx + 8*rdi]
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	movupd	xmm2, xmmword ptr [rcx + 8*rdi]
	addpd	xmm2, xmm0
	movupd	xmm0, xmmword ptr [rcx + 8*rdi + 16]
	addpd	xmm0, xmm1
	movupd	xmmword ptr [r8 + 8*rdi], xmm2
	movupd	xmmword ptr [r8 + 8*rdi + 16], xmm0
	movupd	xmm0, xmmword ptr [rdx + 8*rdi + 32]
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 48]
	movupd	xmm2, xmmword ptr [rcx + 8*rdi + 32]
	addpd	xmm2, xmm0
	movupd	xmm0, xmmword ptr [rcx + 8*rdi + 48]
	addpd	xmm0, xmm1
	movupd	xmmword ptr [r8 + 8*rdi + 32], xmm2
	movupd	xmmword ptr [r8 + 8*rdi + 48], xmm0
	add	rdi, 8
	add	rax, 2
	jne	.LBB0_106
	jmp	.LBB0_107
.LBB0_204:
	lea	rsi, [r8 + 8*r10]
	lea	rax, [rdx + 8*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 8*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_213
# %bb.205:
	and	al, dil
	jne	.LBB0_213
# %bb.206:
	mov	esi, r10d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r9, rax
	shr	r9, 2
	add	r9, 1
	test	rax, rax
	je	.LBB0_207
# %bb.208:
	mov	rax, r9
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_209:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm0, xmmword ptr [rdx + 8*rdi]
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	movupd	xmm2, xmmword ptr [rcx + 8*rdi]
	subpd	xmm0, xmm2
	movupd	xmm2, xmmword ptr [rcx + 8*rdi + 16]
	subpd	xmm1, xmm2
	movupd	xmmword ptr [r8 + 8*rdi], xmm0
	movupd	xmmword ptr [r8 + 8*rdi + 16], xmm1
	movupd	xmm0, xmmword ptr [rdx + 8*rdi + 32]
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 48]
	movupd	xmm2, xmmword ptr [rcx + 8*rdi + 32]
	subpd	xmm0, xmm2
	movupd	xmm2, xmmword ptr [rcx + 8*rdi + 48]
	subpd	xmm1, xmm2
	movupd	xmmword ptr [r8 + 8*rdi + 32], xmm0
	movupd	xmmword ptr [r8 + 8*rdi + 48], xmm1
	add	rdi, 8
	add	rax, 2
	jne	.LBB0_209
	jmp	.LBB0_210
.LBB0_279:
	lea	rsi, [r8 + 4*r10]
	lea	rax, [rdx + 4*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 4*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_288
# %bb.280:
	and	al, dil
	jne	.LBB0_288
# %bb.281:
	mov	esi, r10d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r9, rax
	shr	r9, 3
	add	r9, 1
	test	rax, rax
	je	.LBB0_282
# %bb.283:
	mov	rax, r9
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_284:                              # =>This Inner Loop Header: Depth=1
	movups	xmm0, xmmword ptr [rdx + 4*rdi]
	movups	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	movups	xmm2, xmmword ptr [rcx + 4*rdi]
	mulps	xmm2, xmm0
	movups	xmm0, xmmword ptr [rcx + 4*rdi + 16]
	mulps	xmm0, xmm1
	movups	xmmword ptr [r8 + 4*rdi], xmm2
	movups	xmmword ptr [r8 + 4*rdi + 16], xmm0
	movups	xmm0, xmmword ptr [rdx + 4*rdi + 32]
	movups	xmm1, xmmword ptr [rdx + 4*rdi + 48]
	movups	xmm2, xmmword ptr [rcx + 4*rdi + 32]
	mulps	xmm2, xmm0
	movups	xmm0, xmmword ptr [rcx + 4*rdi + 48]
	mulps	xmm0, xmm1
	movups	xmmword ptr [r8 + 4*rdi + 32], xmm2
	movups	xmmword ptr [r8 + 4*rdi + 48], xmm0
	add	rdi, 16
	add	rax, 2
	jne	.LBB0_284
	jmp	.LBB0_285
.LBB0_88:
	lea	rsi, [r8 + 4*r10]
	lea	rax, [rdx + 4*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 4*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_97
# %bb.89:
	and	al, dil
	jne	.LBB0_97
# %bb.90:
	mov	esi, r10d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r9, rax
	shr	r9, 3
	add	r9, 1
	test	rax, rax
	je	.LBB0_91
# %bb.92:
	mov	rax, r9
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_93:                               # =>This Inner Loop Header: Depth=1
	movups	xmm0, xmmword ptr [rdx + 4*rdi]
	movups	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	movups	xmm2, xmmword ptr [rcx + 4*rdi]
	addps	xmm2, xmm0
	movups	xmm0, xmmword ptr [rcx + 4*rdi + 16]
	addps	xmm0, xmm1
	movups	xmmword ptr [r8 + 4*rdi], xmm2
	movups	xmmword ptr [r8 + 4*rdi + 16], xmm0
	movups	xmm0, xmmword ptr [rdx + 4*rdi + 32]
	movups	xmm1, xmmword ptr [rdx + 4*rdi + 48]
	movups	xmm2, xmmword ptr [rcx + 4*rdi + 32]
	addps	xmm2, xmm0
	movups	xmm0, xmmword ptr [rcx + 4*rdi + 48]
	addps	xmm0, xmm1
	movups	xmmword ptr [r8 + 4*rdi + 32], xmm2
	movups	xmmword ptr [r8 + 4*rdi + 48], xmm0
	add	rdi, 16
	add	rax, 2
	jne	.LBB0_93
	jmp	.LBB0_94
.LBB0_191:
	lea	rsi, [r8 + 4*r10]
	lea	rax, [rdx + 4*r10]
	cmp	rax, r8
	seta	r9b
	lea	rax, [rcx + 4*r10]
	cmp	rsi, rdx
	seta	r11b
	cmp	rax, r8
	seta	al
	cmp	rsi, rcx
	seta	dil
	xor	esi, esi
	test	r9b, r11b
	jne	.LBB0_200
# %bb.192:
	and	al, dil
	jne	.LBB0_200
# %bb.193:
	mov	esi, r10d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r9, rax
	shr	r9, 3
	add	r9, 1
	test	rax, rax
	je	.LBB0_194
# %bb.195:
	mov	rax, r9
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_196:                              # =>This Inner Loop Header: Depth=1
	movups	xmm0, xmmword ptr [rdx + 4*rdi]
	movups	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	movups	xmm2, xmmword ptr [rcx + 4*rdi]
	subps	xmm0, xmm2
	movups	xmm2, xmmword ptr [rcx + 4*rdi + 16]
	subps	xmm1, xmm2
	movups	xmmword ptr [r8 + 4*rdi], xmm0
	movups	xmmword ptr [r8 + 4*rdi + 16], xmm1
	movups	xmm0, xmmword ptr [rdx + 4*rdi + 32]
	movups	xmm1, xmmword ptr [rdx + 4*rdi + 48]
	movups	xmm2, xmmword ptr [rcx + 4*rdi + 32]
	subps	xmm0, xmm2
	movups	xmm2, xmmword ptr [rcx + 4*rdi + 48]
	subps	xmm1, xmm2
	movups	xmmword ptr [r8 + 4*rdi + 32], xmm0
	movups	xmmword ptr [r8 + 4*rdi + 48], xmm1
	add	rdi, 16
	add	rax, 2
	jne	.LBB0_196
	jmp	.LBB0_197
.LBB0_258:
	xor	edi, edi
.LBB0_261:
	test	r9b, 1
	je	.LBB0_263
# %bb.262:
	movdqu	xmm0, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	movdqu	xmm2, xmmword ptr [rcx + 4*rdi]
	pmulld	xmm2, xmm0
	movdqu	xmm0, xmmword ptr [rcx + 4*rdi + 16]
	pmulld	xmm0, xmm1
	movdqu	xmmword ptr [r8 + 4*rdi], xmm2
	movdqu	xmmword ptr [r8 + 4*rdi + 16], xmm0
.LBB0_263:
	cmp	rsi, r10
	jne	.LBB0_264
	jmp	.LBB0_305
.LBB0_162:
	xor	edi, edi
.LBB0_165:
	test	r9b, 1
	je	.LBB0_167
# %bb.166:
	movdqu	xmm0, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	movdqu	xmm2, xmmword ptr [rcx + 4*rdi]
	psubd	xmm0, xmm2
	movdqu	xmm2, xmmword ptr [rcx + 4*rdi + 16]
	psubd	xmm1, xmm2
	movdqu	xmmword ptr [r8 + 4*rdi], xmm0
	movdqu	xmmword ptr [r8 + 4*rdi + 16], xmm1
.LBB0_167:
	cmp	rsi, r10
	jne	.LBB0_168
	jmp	.LBB0_305
.LBB0_245:
	xor	edi, edi
.LBB0_248:
	test	r9b, 1
	je	.LBB0_250
# %bb.249:
	movdqu	xmm0, xmmword ptr [rdx + 2*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi + 16]
	movdqu	xmm2, xmmword ptr [rcx + 2*rdi]
	pmullw	xmm2, xmm0
	movdqu	xmm0, xmmword ptr [rcx + 2*rdi + 16]
	pmullw	xmm0, xmm1
	movdqu	xmmword ptr [r8 + 2*rdi], xmm2
	movdqu	xmmword ptr [r8 + 2*rdi + 16], xmm0
.LBB0_250:
	cmp	rsi, r10
	jne	.LBB0_251
	jmp	.LBB0_305
.LBB0_46:
	xor	edi, edi
.LBB0_49:
	test	r9b, 1
	je	.LBB0_51
# %bb.50:
	movdqu	xmm0, xmmword ptr [rdx + 2*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi + 16]
	movdqu	xmm2, xmmword ptr [rcx + 2*rdi]
	paddw	xmm2, xmm0
	movdqu	xmm0, xmmword ptr [rcx + 2*rdi + 16]
	paddw	xmm0, xmm1
	movdqu	xmmword ptr [r8 + 2*rdi], xmm2
	movdqu	xmmword ptr [r8 + 2*rdi + 16], xmm0
.LBB0_51:
	cmp	rsi, r10
	jne	.LBB0_52
	jmp	.LBB0_305
.LBB0_133:
	xor	edi, edi
.LBB0_136:
	test	r9b, 1
	je	.LBB0_138
# %bb.137:
	movdqu	xmm0, xmmword ptr [rdx + rdi]
	movdqu	xmm1, xmmword ptr [rdx + rdi + 16]
	movdqu	xmm2, xmmword ptr [rcx + rdi]
	psubb	xmm0, xmm2
	movdqu	xmm2, xmmword ptr [rcx + rdi + 16]
	psubb	xmm1, xmm2
	movdqu	xmmword ptr [r8 + rdi], xmm0
	movdqu	xmmword ptr [r8 + rdi + 16], xmm1
.LBB0_138:
	cmp	rsi, r10
	jne	.LBB0_139
	jmp	.LBB0_305
.LBB0_149:
	xor	edi, edi
.LBB0_152:
	test	r9b, 1
	je	.LBB0_154
# %bb.153:
	movdqu	xmm0, xmmword ptr [rdx + 2*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi + 16]
	movdqu	xmm2, xmmword ptr [rcx + 2*rdi]
	psubw	xmm0, xmm2
	movdqu	xmm2, xmmword ptr [rcx + 2*rdi + 16]
	psubw	xmm1, xmm2
	movdqu	xmmword ptr [r8 + 2*rdi], xmm0
	movdqu	xmmword ptr [r8 + 2*rdi + 16], xmm1
.LBB0_154:
	cmp	rsi, r10
	jne	.LBB0_155
	jmp	.LBB0_305
.LBB0_75:
	xor	edi, edi
.LBB0_78:
	test	r9b, 1
	je	.LBB0_80
# %bb.79:
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	movdqu	xmm2, xmmword ptr [rcx + 8*rdi]
	paddq	xmm2, xmm0
	movdqu	xmm0, xmmword ptr [rcx + 8*rdi + 16]
	paddq	xmm0, xmm1
	movdqu	xmmword ptr [r8 + 8*rdi], xmm2
	movdqu	xmmword ptr [r8 + 8*rdi + 16], xmm0
.LBB0_80:
	cmp	rsi, r10
	jne	.LBB0_81
	jmp	.LBB0_305
.LBB0_178:
	xor	edi, edi
.LBB0_181:
	test	r9b, 1
	je	.LBB0_183
# %bb.182:
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	movdqu	xmm2, xmmword ptr [rcx + 8*rdi]
	psubq	xmm0, xmm2
	movdqu	xmm2, xmmword ptr [rcx + 8*rdi + 16]
	psubq	xmm1, xmm2
	movdqu	xmmword ptr [r8 + 8*rdi], xmm0
	movdqu	xmmword ptr [r8 + 8*rdi + 16], xmm1
.LBB0_183:
	cmp	rsi, r10
	jne	.LBB0_184
	jmp	.LBB0_305
.LBB0_59:
	xor	edi, edi
.LBB0_62:
	test	r9b, 1
	je	.LBB0_64
# %bb.63:
	movdqu	xmm0, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	movdqu	xmm2, xmmword ptr [rcx + 4*rdi]
	paddd	xmm2, xmm0
	movdqu	xmm0, xmmword ptr [rcx + 4*rdi + 16]
	paddd	xmm0, xmm1
	movdqu	xmmword ptr [r8 + 4*rdi], xmm2
	movdqu	xmmword ptr [r8 + 4*rdi + 16], xmm0
.LBB0_64:
	cmp	rsi, r10
	jne	.LBB0_65
	jmp	.LBB0_305
.LBB0_229:
	xor	eax, eax
.LBB0_232:
	test	r9b, 1
	je	.LBB0_234
# %bb.233:
	movdqu	xmm1, xmmword ptr [rdx + rax]
	movdqu	xmm2, xmmword ptr [rdx + rax + 16]
	movdqu	xmm3, xmmword ptr [rcx + rax]
	movdqu	xmm0, xmmword ptr [rcx + rax + 16]
	pmovzxbw	xmm4, xmm1                      # xmm4 = xmm1[0],zero,xmm1[1],zero,xmm1[2],zero,xmm1[3],zero,xmm1[4],zero,xmm1[5],zero,xmm1[6],zero,xmm1[7],zero
	punpckhbw	xmm1, xmm1              # xmm1 = xmm1[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	pmovzxbw	xmm5, xmm3                      # xmm5 = xmm3[0],zero,xmm3[1],zero,xmm3[2],zero,xmm3[3],zero,xmm3[4],zero,xmm3[5],zero,xmm3[6],zero,xmm3[7],zero
	punpckhbw	xmm3, xmm3              # xmm3 = xmm3[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	pmullw	xmm3, xmm1
	movdqa	xmm1, xmmword ptr [rip + .LCPI0_0] # xmm1 = [255,255,255,255,255,255,255,255]
	pand	xmm3, xmm1
	pmullw	xmm5, xmm4
	pand	xmm5, xmm1
	packuswb	xmm5, xmm3
	pmovzxbw	xmm3, xmm2                      # xmm3 = xmm2[0],zero,xmm2[1],zero,xmm2[2],zero,xmm2[3],zero,xmm2[4],zero,xmm2[5],zero,xmm2[6],zero,xmm2[7],zero
	punpckhbw	xmm2, xmm2              # xmm2 = xmm2[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	pmovzxbw	xmm4, xmm0                      # xmm4 = xmm0[0],zero,xmm0[1],zero,xmm0[2],zero,xmm0[3],zero,xmm0[4],zero,xmm0[5],zero,xmm0[6],zero,xmm0[7],zero
	punpckhbw	xmm0, xmm0              # xmm0 = xmm0[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	pmullw	xmm0, xmm2
	pand	xmm0, xmm1
	pmullw	xmm4, xmm3
	pand	xmm4, xmm1
	packuswb	xmm4, xmm0
	movdqu	xmmword ptr [r8 + rax], xmm5
	movdqu	xmmword ptr [r8 + rax + 16], xmm4
.LBB0_234:
	cmp	rdi, r10
	jne	.LBB0_235
	jmp	.LBB0_305
.LBB0_30:
	xor	edi, edi
.LBB0_33:
	test	r9b, 1
	je	.LBB0_35
# %bb.34:
	movdqu	xmm0, xmmword ptr [rdx + rdi]
	movdqu	xmm1, xmmword ptr [rdx + rdi + 16]
	movdqu	xmm2, xmmword ptr [rcx + rdi]
	paddb	xmm2, xmm0
	movdqu	xmm0, xmmword ptr [rcx + rdi + 16]
	paddb	xmm0, xmm1
	movdqu	xmmword ptr [r8 + rdi], xmm2
	movdqu	xmmword ptr [r8 + rdi + 16], xmm0
.LBB0_35:
	cmp	rsi, r10
	jne	.LBB0_36
	jmp	.LBB0_305
.LBB0_295:
	xor	edi, edi
.LBB0_298:
	test	r9b, 1
	je	.LBB0_300
# %bb.299:
	movupd	xmm0, xmmword ptr [rdx + 8*rdi]
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	movupd	xmm2, xmmword ptr [rcx + 8*rdi]
	mulpd	xmm2, xmm0
	movupd	xmm0, xmmword ptr [rcx + 8*rdi + 16]
	mulpd	xmm0, xmm1
	movupd	xmmword ptr [r8 + 8*rdi], xmm2
	movupd	xmmword ptr [r8 + 8*rdi + 16], xmm0
.LBB0_300:
	cmp	rsi, r10
	jne	.LBB0_301
	jmp	.LBB0_305
.LBB0_104:
	xor	edi, edi
.LBB0_107:
	test	r9b, 1
	je	.LBB0_109
# %bb.108:
	movupd	xmm0, xmmword ptr [rdx + 8*rdi]
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	movupd	xmm2, xmmword ptr [rcx + 8*rdi]
	addpd	xmm2, xmm0
	movupd	xmm0, xmmword ptr [rcx + 8*rdi + 16]
	addpd	xmm0, xmm1
	movupd	xmmword ptr [r8 + 8*rdi], xmm2
	movupd	xmmword ptr [r8 + 8*rdi + 16], xmm0
.LBB0_109:
	cmp	rsi, r10
	jne	.LBB0_110
	jmp	.LBB0_305
.LBB0_207:
	xor	edi, edi
.LBB0_210:
	test	r9b, 1
	je	.LBB0_212
# %bb.211:
	movupd	xmm0, xmmword ptr [rdx + 8*rdi]
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	movupd	xmm2, xmmword ptr [rcx + 8*rdi]
	subpd	xmm0, xmm2
	movupd	xmm2, xmmword ptr [rcx + 8*rdi + 16]
	subpd	xmm1, xmm2
	movupd	xmmword ptr [r8 + 8*rdi], xmm0
	movupd	xmmword ptr [r8 + 8*rdi + 16], xmm1
.LBB0_212:
	cmp	rsi, r10
	jne	.LBB0_213
	jmp	.LBB0_305
.LBB0_282:
	xor	edi, edi
.LBB0_285:
	test	r9b, 1
	je	.LBB0_287
# %bb.286:
	movups	xmm0, xmmword ptr [rdx + 4*rdi]
	movups	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	movups	xmm2, xmmword ptr [rcx + 4*rdi]
	mulps	xmm2, xmm0
	movups	xmm0, xmmword ptr [rcx + 4*rdi + 16]
	mulps	xmm0, xmm1
	movups	xmmword ptr [r8 + 4*rdi], xmm2
	movups	xmmword ptr [r8 + 4*rdi + 16], xmm0
.LBB0_287:
	cmp	rsi, r10
	jne	.LBB0_288
	jmp	.LBB0_305
.LBB0_194:
	xor	edi, edi
.LBB0_197:
	test	r9b, 1
	je	.LBB0_199
# %bb.198:
	movups	xmm0, xmmword ptr [rdx + 4*rdi]
	movups	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	movups	xmm2, xmmword ptr [rcx + 4*rdi]
	subps	xmm0, xmm2
	movups	xmm2, xmmword ptr [rcx + 4*rdi + 16]
	subps	xmm1, xmm2
	movups	xmmword ptr [r8 + 4*rdi], xmm0
	movups	xmmword ptr [r8 + 4*rdi + 16], xmm1
.LBB0_199:
	cmp	rsi, r10
	jne	.LBB0_200
	jmp	.LBB0_305
.LBB0_91:
	xor	edi, edi
.LBB0_94:
	test	r9b, 1
	je	.LBB0_96
# %bb.95:
	movups	xmm0, xmmword ptr [rdx + 4*rdi]
	movups	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	movups	xmm2, xmmword ptr [rcx + 4*rdi]
	addps	xmm2, xmm0
	movups	xmm0, xmmword ptr [rcx + 4*rdi + 16]
	addps	xmm0, xmm1
	movups	xmmword ptr [r8 + 4*rdi], xmm2
	movups	xmmword ptr [r8 + 4*rdi + 16], xmm0
.LBB0_96:
	cmp	rsi, r10
	jne	.LBB0_97
	jmp	.LBB0_305
.Lfunc_end0:
	.size	arithmetic_binary_sse4, .Lfunc_end0-arithmetic_binary_sse4
                                        # -- End function
	.section	.rodata.cst16,"aM",@progbits,16
	.p2align	4                               # -- Begin function arithmetic_arr_scalar_sse4
.LCPI1_0:
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.text
	.globl	arithmetic_arr_scalar_sse4
	.p2align	4, 0x90
	.type	arithmetic_arr_scalar_sse4,@function
arithmetic_arr_scalar_sse4:             # @arithmetic_arr_scalar_sse4
# %bb.0:
	push	rbp
	mov	rbp, rsp
	and	rsp, -8
                                        # kill: def $esi killed $esi def $rsi
                                        # kill: def $edi killed $edi def $rdi
	cmp	sil, 23
	ja	.LBB1_322
# %bb.1:
	movzx	eax, sil
	mov	esi, 2097153
	bt	rsi, rax
	jb	.LBB1_11
# %bb.2:
	mov	esi, 4194306
	bt	rsi, rax
	jb	.LBB1_18
# %bb.3:
	mov	esi, 8388612
	bt	rsi, rax
	jae	.LBB1_322
# %bb.4:
	cmp	edi, 7
	jg	.LBB1_25
# %bb.5:
	lea	eax, [rdi - 2]
	cmp	eax, 2
	jb	.LBB1_43
# %bb.6:
	lea	eax, [rdi - 4]
	cmp	eax, 2
	jb	.LBB1_46
# %bb.7:
	add	edi, -6
	cmp	edi, 2
	jae	.LBB1_322
# %bb.8:
	test	r9d, r9d
	jle	.LBB1_322
# %bb.9:
	mov	eax, dword ptr [rcx]
	mov	r10d, r9d
	cmp	r9d, 8
	jb	.LBB1_10
# %bb.79:
	lea	rcx, [rdx + 4*r10]
	cmp	rcx, r8
	jbe	.LBB1_135
# %bb.80:
	lea	rcx, [r8 + 4*r10]
	cmp	rcx, rdx
	jbe	.LBB1_135
.LBB1_10:
	xor	esi, esi
.LBB1_190:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB1_192
	.p2align	4, 0x90
.LBB1_191:                              # =>This Inner Loop Header: Depth=1
	mov	ecx, dword ptr [rdx + 4*rsi]
	imul	ecx, eax
	mov	dword ptr [r8 + 4*rsi], ecx
	add	rsi, 1
	add	rdi, -1
	jne	.LBB1_191
.LBB1_192:
	cmp	r9, 3
	jb	.LBB1_322
	.p2align	4, 0x90
.LBB1_193:                              # =>This Inner Loop Header: Depth=1
	mov	ecx, dword ptr [rdx + 4*rsi]
	imul	ecx, eax
	mov	dword ptr [r8 + 4*rsi], ecx
	mov	ecx, dword ptr [rdx + 4*rsi + 4]
	imul	ecx, eax
	mov	dword ptr [r8 + 4*rsi + 4], ecx
	mov	ecx, dword ptr [rdx + 4*rsi + 8]
	imul	ecx, eax
	mov	dword ptr [r8 + 4*rsi + 8], ecx
	mov	ecx, dword ptr [rdx + 4*rsi + 12]
	imul	ecx, eax
	mov	dword ptr [r8 + 4*rsi + 12], ecx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB1_193
	jmp	.LBB1_322
.LBB1_11:
	cmp	edi, 7
	jg	.LBB1_31
# %bb.12:
	lea	eax, [rdi - 2]
	cmp	eax, 2
	jb	.LBB1_49
# %bb.13:
	lea	eax, [rdi - 4]
	cmp	eax, 2
	jb	.LBB1_52
# %bb.14:
	add	edi, -6
	cmp	edi, 2
	jae	.LBB1_322
# %bb.15:
	test	r9d, r9d
	jle	.LBB1_322
# %bb.16:
	mov	eax, dword ptr [rcx]
	mov	r10d, r9d
	cmp	r9d, 8
	jb	.LBB1_17
# %bb.82:
	lea	rcx, [rdx + 4*r10]
	cmp	rcx, r8
	jbe	.LBB1_138
# %bb.83:
	lea	rcx, [r8 + 4*r10]
	cmp	rcx, rdx
	jbe	.LBB1_138
.LBB1_17:
	xor	esi, esi
.LBB1_254:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB1_256
	.p2align	4, 0x90
.LBB1_255:                              # =>This Inner Loop Header: Depth=1
	mov	ecx, dword ptr [rdx + 4*rsi]
	add	ecx, eax
	mov	dword ptr [r8 + 4*rsi], ecx
	add	rsi, 1
	add	rdi, -1
	jne	.LBB1_255
.LBB1_256:
	cmp	r9, 3
	jb	.LBB1_322
	.p2align	4, 0x90
.LBB1_257:                              # =>This Inner Loop Header: Depth=1
	mov	ecx, dword ptr [rdx + 4*rsi]
	add	ecx, eax
	mov	dword ptr [r8 + 4*rsi], ecx
	mov	ecx, dword ptr [rdx + 4*rsi + 4]
	add	ecx, eax
	mov	dword ptr [r8 + 4*rsi + 4], ecx
	mov	ecx, dword ptr [rdx + 4*rsi + 8]
	add	ecx, eax
	mov	dword ptr [r8 + 4*rsi + 8], ecx
	mov	ecx, dword ptr [rdx + 4*rsi + 12]
	add	ecx, eax
	mov	dword ptr [r8 + 4*rsi + 12], ecx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB1_257
	jmp	.LBB1_322
.LBB1_18:
	cmp	edi, 7
	jg	.LBB1_37
# %bb.19:
	lea	eax, [rdi - 2]
	cmp	eax, 2
	jb	.LBB1_55
# %bb.20:
	lea	eax, [rdi - 4]
	cmp	eax, 2
	jb	.LBB1_58
# %bb.21:
	add	edi, -6
	cmp	edi, 2
	jae	.LBB1_322
# %bb.22:
	test	r9d, r9d
	jle	.LBB1_322
# %bb.23:
	mov	eax, dword ptr [rcx]
	mov	r10d, r9d
	cmp	r9d, 8
	jb	.LBB1_24
# %bb.85:
	lea	rcx, [rdx + 4*r10]
	cmp	rcx, r8
	jbe	.LBB1_141
# %bb.86:
	lea	rcx, [r8 + 4*r10]
	cmp	rcx, rdx
	jbe	.LBB1_141
.LBB1_24:
	xor	esi, esi
.LBB1_198:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB1_200
	.p2align	4, 0x90
.LBB1_199:                              # =>This Inner Loop Header: Depth=1
	mov	ecx, dword ptr [rdx + 4*rsi]
	sub	ecx, eax
	mov	dword ptr [r8 + 4*rsi], ecx
	add	rsi, 1
	add	rdi, -1
	jne	.LBB1_199
.LBB1_200:
	cmp	r9, 3
	jb	.LBB1_322
	.p2align	4, 0x90
.LBB1_201:                              # =>This Inner Loop Header: Depth=1
	mov	ecx, dword ptr [rdx + 4*rsi]
	sub	ecx, eax
	mov	dword ptr [r8 + 4*rsi], ecx
	mov	ecx, dword ptr [rdx + 4*rsi + 4]
	sub	ecx, eax
	mov	dword ptr [r8 + 4*rsi + 4], ecx
	mov	ecx, dword ptr [rdx + 4*rsi + 8]
	sub	ecx, eax
	mov	dword ptr [r8 + 4*rsi + 8], ecx
	mov	ecx, dword ptr [rdx + 4*rsi + 12]
	sub	ecx, eax
	mov	dword ptr [r8 + 4*rsi + 12], ecx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB1_201
	jmp	.LBB1_322
.LBB1_25:
	lea	eax, [rdi - 8]
	cmp	eax, 2
	jb	.LBB1_61
# %bb.26:
	cmp	edi, 11
	je	.LBB1_70
# %bb.27:
	cmp	edi, 12
	jne	.LBB1_322
# %bb.28:
	test	r9d, r9d
	jle	.LBB1_322
# %bb.29:
	movsd	xmm0, qword ptr [rcx]           # xmm0 = mem[0],zero
	mov	eax, r9d
	cmp	r9d, 4
	jb	.LBB1_30
# %bb.117:
	lea	rcx, [rdx + 8*rax]
	cmp	rcx, r8
	jbe	.LBB1_168
# %bb.118:
	lea	rcx, [r8 + 8*rax]
	cmp	rcx, rdx
	jbe	.LBB1_168
.LBB1_30:
	xor	ecx, ecx
.LBB1_278:
	mov	rsi, rcx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB1_280
	.p2align	4, 0x90
.LBB1_279:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm1, qword ptr [rdx + 8*rcx]   # xmm1 = mem[0],zero
	mulsd	xmm1, xmm0
	movsd	qword ptr [r8 + 8*rcx], xmm1
	add	rcx, 1
	add	rdi, -1
	jne	.LBB1_279
.LBB1_280:
	cmp	rsi, 3
	jb	.LBB1_322
	.p2align	4, 0x90
.LBB1_281:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm1, qword ptr [rdx + 8*rcx]   # xmm1 = mem[0],zero
	mulsd	xmm1, xmm0
	movsd	qword ptr [r8 + 8*rcx], xmm1
	movsd	xmm1, qword ptr [rdx + 8*rcx + 8] # xmm1 = mem[0],zero
	mulsd	xmm1, xmm0
	movsd	qword ptr [r8 + 8*rcx + 8], xmm1
	movsd	xmm1, qword ptr [rdx + 8*rcx + 16] # xmm1 = mem[0],zero
	mulsd	xmm1, xmm0
	movsd	qword ptr [r8 + 8*rcx + 16], xmm1
	movsd	xmm1, qword ptr [rdx + 8*rcx + 24] # xmm1 = mem[0],zero
	mulsd	xmm1, xmm0
	movsd	qword ptr [r8 + 8*rcx + 24], xmm1
	add	rcx, 4
	cmp	rax, rcx
	jne	.LBB1_281
	jmp	.LBB1_322
.LBB1_31:
	lea	eax, [rdi - 8]
	cmp	eax, 2
	jb	.LBB1_64
# %bb.32:
	cmp	edi, 11
	je	.LBB1_73
# %bb.33:
	cmp	edi, 12
	jne	.LBB1_322
# %bb.34:
	test	r9d, r9d
	jle	.LBB1_322
# %bb.35:
	movsd	xmm0, qword ptr [rcx]           # xmm0 = mem[0],zero
	mov	eax, r9d
	cmp	r9d, 4
	jb	.LBB1_36
# %bb.120:
	lea	rcx, [rdx + 8*rax]
	cmp	rcx, r8
	jbe	.LBB1_171
# %bb.121:
	lea	rcx, [r8 + 8*rax]
	cmp	rcx, rdx
	jbe	.LBB1_171
.LBB1_36:
	xor	ecx, ecx
.LBB1_286:
	mov	rsi, rcx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB1_288
	.p2align	4, 0x90
.LBB1_287:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm1, qword ptr [rdx + 8*rcx]   # xmm1 = mem[0],zero
	addsd	xmm1, xmm0
	movsd	qword ptr [r8 + 8*rcx], xmm1
	add	rcx, 1
	add	rdi, -1
	jne	.LBB1_287
.LBB1_288:
	cmp	rsi, 3
	jb	.LBB1_322
	.p2align	4, 0x90
.LBB1_289:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm1, qword ptr [rdx + 8*rcx]   # xmm1 = mem[0],zero
	addsd	xmm1, xmm0
	movsd	qword ptr [r8 + 8*rcx], xmm1
	movsd	xmm1, qword ptr [rdx + 8*rcx + 8] # xmm1 = mem[0],zero
	addsd	xmm1, xmm0
	movsd	qword ptr [r8 + 8*rcx + 8], xmm1
	movsd	xmm1, qword ptr [rdx + 8*rcx + 16] # xmm1 = mem[0],zero
	addsd	xmm1, xmm0
	movsd	qword ptr [r8 + 8*rcx + 16], xmm1
	movsd	xmm1, qword ptr [rdx + 8*rcx + 24] # xmm1 = mem[0],zero
	addsd	xmm1, xmm0
	movsd	qword ptr [r8 + 8*rcx + 24], xmm1
	add	rcx, 4
	cmp	rax, rcx
	jne	.LBB1_289
	jmp	.LBB1_322
.LBB1_37:
	lea	eax, [rdi - 8]
	cmp	eax, 2
	jb	.LBB1_67
# %bb.38:
	cmp	edi, 11
	je	.LBB1_76
# %bb.39:
	cmp	edi, 12
	jne	.LBB1_322
# %bb.40:
	test	r9d, r9d
	jle	.LBB1_322
# %bb.41:
	movsd	xmm0, qword ptr [rcx]           # xmm0 = mem[0],zero
	mov	eax, r9d
	cmp	r9d, 4
	jb	.LBB1_42
# %bb.123:
	lea	rcx, [rdx + 8*rax]
	cmp	rcx, r8
	jbe	.LBB1_174
# %bb.124:
	lea	rcx, [r8 + 8*rax]
	cmp	rcx, rdx
	jbe	.LBB1_174
.LBB1_42:
	xor	ecx, ecx
.LBB1_294:
	mov	rsi, rcx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB1_296
	.p2align	4, 0x90
.LBB1_295:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm1, qword ptr [rdx + 8*rcx]   # xmm1 = mem[0],zero
	subsd	xmm1, xmm0
	movsd	qword ptr [r8 + 8*rcx], xmm1
	add	rcx, 1
	add	rdi, -1
	jne	.LBB1_295
.LBB1_296:
	cmp	rsi, 3
	jb	.LBB1_322
	.p2align	4, 0x90
.LBB1_297:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm1, qword ptr [rdx + 8*rcx]   # xmm1 = mem[0],zero
	subsd	xmm1, xmm0
	movsd	qword ptr [r8 + 8*rcx], xmm1
	movsd	xmm1, qword ptr [rdx + 8*rcx + 8] # xmm1 = mem[0],zero
	subsd	xmm1, xmm0
	movsd	qword ptr [r8 + 8*rcx + 8], xmm1
	movsd	xmm1, qword ptr [rdx + 8*rcx + 16] # xmm1 = mem[0],zero
	subsd	xmm1, xmm0
	movsd	qword ptr [r8 + 8*rcx + 16], xmm1
	movsd	xmm1, qword ptr [rdx + 8*rcx + 24] # xmm1 = mem[0],zero
	subsd	xmm1, xmm0
	movsd	qword ptr [r8 + 8*rcx + 24], xmm1
	add	rcx, 4
	cmp	rax, rcx
	jne	.LBB1_297
	jmp	.LBB1_322
.LBB1_43:
	test	r9d, r9d
	jle	.LBB1_322
# %bb.44:
	mov	cl, byte ptr [rcx]
	mov	r10d, r9d
	cmp	r9d, 32
	jb	.LBB1_45
# %bb.88:
	lea	rax, [rdx + r10]
	cmp	rax, r8
	jbe	.LBB1_144
# %bb.89:
	lea	rax, [r8 + r10]
	cmp	rax, rdx
	jbe	.LBB1_144
.LBB1_45:
	xor	edi, edi
.LBB1_262:
	mov	r9, rdi
	not	r9
	add	r9, r10
	mov	rsi, r10
	and	rsi, 3
	je	.LBB1_264
	.p2align	4, 0x90
.LBB1_263:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rdi]
	mul	cl
	mov	byte ptr [r8 + rdi], al
	add	rdi, 1
	add	rsi, -1
	jne	.LBB1_263
.LBB1_264:
	cmp	r9, 3
	jb	.LBB1_322
	.p2align	4, 0x90
.LBB1_265:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rdi]
	mul	cl
	mov	byte ptr [r8 + rdi], al
	movzx	eax, byte ptr [rdx + rdi + 1]
	mul	cl
	mov	byte ptr [r8 + rdi + 1], al
	movzx	eax, byte ptr [rdx + rdi + 2]
	mul	cl
	mov	byte ptr [r8 + rdi + 2], al
	movzx	eax, byte ptr [rdx + rdi + 3]
	mul	cl
	mov	byte ptr [r8 + rdi + 3], al
	add	rdi, 4
	cmp	r10, rdi
	jne	.LBB1_265
	jmp	.LBB1_322
.LBB1_46:
	test	r9d, r9d
	jle	.LBB1_322
# %bb.47:
	movzx	eax, word ptr [rcx]
	mov	r10d, r9d
	cmp	r9d, 16
	jb	.LBB1_48
# %bb.91:
	lea	rcx, [rdx + 2*r10]
	cmp	rcx, r8
	jbe	.LBB1_147
# %bb.92:
	lea	rcx, [r8 + 2*r10]
	cmp	rcx, rdx
	jbe	.LBB1_147
.LBB1_48:
	xor	esi, esi
.LBB1_206:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB1_208
	.p2align	4, 0x90
.LBB1_207:                              # =>This Inner Loop Header: Depth=1
	movzx	ecx, word ptr [rdx + 2*rsi]
	imul	cx, ax
	mov	word ptr [r8 + 2*rsi], cx
	add	rsi, 1
	add	rdi, -1
	jne	.LBB1_207
.LBB1_208:
	cmp	r9, 3
	jb	.LBB1_322
	.p2align	4, 0x90
.LBB1_209:                              # =>This Inner Loop Header: Depth=1
	movzx	ecx, word ptr [rdx + 2*rsi]
	imul	cx, ax
	mov	word ptr [r8 + 2*rsi], cx
	movzx	ecx, word ptr [rdx + 2*rsi + 2]
	imul	cx, ax
	mov	word ptr [r8 + 2*rsi + 2], cx
	movzx	ecx, word ptr [rdx + 2*rsi + 4]
	imul	cx, ax
	mov	word ptr [r8 + 2*rsi + 4], cx
	movzx	ecx, word ptr [rdx + 2*rsi + 6]
	imul	cx, ax
	mov	word ptr [r8 + 2*rsi + 6], cx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB1_209
	jmp	.LBB1_322
.LBB1_49:
	test	r9d, r9d
	jle	.LBB1_322
# %bb.50:
	mov	al, byte ptr [rcx]
	mov	r10d, r9d
	cmp	r9d, 32
	jb	.LBB1_51
# %bb.94:
	lea	rcx, [rdx + r10]
	cmp	rcx, r8
	jbe	.LBB1_150
# %bb.95:
	lea	rcx, [r8 + r10]
	cmp	rcx, rdx
	jbe	.LBB1_150
.LBB1_51:
	xor	esi, esi
.LBB1_270:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB1_272
	.p2align	4, 0x90
.LBB1_271:                              # =>This Inner Loop Header: Depth=1
	movzx	ecx, byte ptr [rdx + rsi]
	add	cl, al
	mov	byte ptr [r8 + rsi], cl
	add	rsi, 1
	add	rdi, -1
	jne	.LBB1_271
.LBB1_272:
	cmp	r9, 3
	jb	.LBB1_322
	.p2align	4, 0x90
.LBB1_273:                              # =>This Inner Loop Header: Depth=1
	movzx	ecx, byte ptr [rdx + rsi]
	add	cl, al
	mov	byte ptr [r8 + rsi], cl
	movzx	ecx, byte ptr [rdx + rsi + 1]
	add	cl, al
	mov	byte ptr [r8 + rsi + 1], cl
	movzx	ecx, byte ptr [rdx + rsi + 2]
	add	cl, al
	mov	byte ptr [r8 + rsi + 2], cl
	movzx	ecx, byte ptr [rdx + rsi + 3]
	add	cl, al
	mov	byte ptr [r8 + rsi + 3], cl
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB1_273
	jmp	.LBB1_322
.LBB1_52:
	test	r9d, r9d
	jle	.LBB1_322
# %bb.53:
	movzx	eax, word ptr [rcx]
	mov	r10d, r9d
	cmp	r9d, 16
	jb	.LBB1_54
# %bb.97:
	lea	rcx, [rdx + 2*r10]
	cmp	rcx, r8
	jbe	.LBB1_153
# %bb.98:
	lea	rcx, [r8 + 2*r10]
	cmp	rcx, rdx
	jbe	.LBB1_153
.LBB1_54:
	xor	esi, esi
.LBB1_214:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB1_216
	.p2align	4, 0x90
.LBB1_215:                              # =>This Inner Loop Header: Depth=1
	movzx	ecx, word ptr [rdx + 2*rsi]
	add	cx, ax
	mov	word ptr [r8 + 2*rsi], cx
	add	rsi, 1
	add	rdi, -1
	jne	.LBB1_215
.LBB1_216:
	cmp	r9, 3
	jb	.LBB1_322
	.p2align	4, 0x90
.LBB1_217:                              # =>This Inner Loop Header: Depth=1
	movzx	ecx, word ptr [rdx + 2*rsi]
	add	cx, ax
	mov	word ptr [r8 + 2*rsi], cx
	movzx	ecx, word ptr [rdx + 2*rsi + 2]
	add	cx, ax
	mov	word ptr [r8 + 2*rsi + 2], cx
	movzx	ecx, word ptr [rdx + 2*rsi + 4]
	add	cx, ax
	mov	word ptr [r8 + 2*rsi + 4], cx
	movzx	ecx, word ptr [rdx + 2*rsi + 6]
	add	cx, ax
	mov	word ptr [r8 + 2*rsi + 6], cx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB1_217
	jmp	.LBB1_322
.LBB1_55:
	test	r9d, r9d
	jle	.LBB1_322
# %bb.56:
	mov	al, byte ptr [rcx]
	mov	r10d, r9d
	cmp	r9d, 32
	jb	.LBB1_57
# %bb.100:
	lea	rcx, [rdx + r10]
	cmp	rcx, r8
	jbe	.LBB1_156
# %bb.101:
	lea	rcx, [r8 + r10]
	cmp	rcx, rdx
	jbe	.LBB1_156
.LBB1_57:
	xor	esi, esi
.LBB1_222:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB1_224
	.p2align	4, 0x90
.LBB1_223:                              # =>This Inner Loop Header: Depth=1
	movzx	ecx, byte ptr [rdx + rsi]
	sub	cl, al
	mov	byte ptr [r8 + rsi], cl
	add	rsi, 1
	add	rdi, -1
	jne	.LBB1_223
.LBB1_224:
	cmp	r9, 3
	jb	.LBB1_322
	.p2align	4, 0x90
.LBB1_225:                              # =>This Inner Loop Header: Depth=1
	movzx	ecx, byte ptr [rdx + rsi]
	sub	cl, al
	mov	byte ptr [r8 + rsi], cl
	movzx	ecx, byte ptr [rdx + rsi + 1]
	sub	cl, al
	mov	byte ptr [r8 + rsi + 1], cl
	movzx	ecx, byte ptr [rdx + rsi + 2]
	sub	cl, al
	mov	byte ptr [r8 + rsi + 2], cl
	movzx	ecx, byte ptr [rdx + rsi + 3]
	sub	cl, al
	mov	byte ptr [r8 + rsi + 3], cl
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB1_225
	jmp	.LBB1_322
.LBB1_58:
	test	r9d, r9d
	jle	.LBB1_322
# %bb.59:
	movzx	eax, word ptr [rcx]
	mov	r10d, r9d
	cmp	r9d, 16
	jb	.LBB1_60
# %bb.103:
	lea	rcx, [rdx + 2*r10]
	cmp	rcx, r8
	jbe	.LBB1_159
# %bb.104:
	lea	rcx, [r8 + 2*r10]
	cmp	rcx, rdx
	jbe	.LBB1_159
.LBB1_60:
	xor	esi, esi
.LBB1_230:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB1_232
	.p2align	4, 0x90
.LBB1_231:                              # =>This Inner Loop Header: Depth=1
	movzx	ecx, word ptr [rdx + 2*rsi]
	sub	ecx, eax
	mov	word ptr [r8 + 2*rsi], cx
	add	rsi, 1
	add	rdi, -1
	jne	.LBB1_231
.LBB1_232:
	cmp	r9, 3
	jb	.LBB1_322
	.p2align	4, 0x90
.LBB1_233:                              # =>This Inner Loop Header: Depth=1
	movzx	ecx, word ptr [rdx + 2*rsi]
	sub	ecx, eax
	mov	word ptr [r8 + 2*rsi], cx
	movzx	ecx, word ptr [rdx + 2*rsi + 2]
	sub	ecx, eax
	mov	word ptr [r8 + 2*rsi + 2], cx
	movzx	ecx, word ptr [rdx + 2*rsi + 4]
	sub	ecx, eax
	mov	word ptr [r8 + 2*rsi + 4], cx
	movzx	ecx, word ptr [rdx + 2*rsi + 6]
	sub	ecx, eax
	mov	word ptr [r8 + 2*rsi + 6], cx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB1_233
	jmp	.LBB1_322
.LBB1_61:
	test	r9d, r9d
	jle	.LBB1_322
# %bb.62:
	mov	rax, qword ptr [rcx]
	mov	esi, r9d
	lea	rdi, [rsi - 1]
	mov	r9d, esi
	and	r9d, 3
	cmp	rdi, 3
	jae	.LBB1_106
# %bb.63:
	xor	edi, edi
	jmp	.LBB1_108
.LBB1_64:
	test	r9d, r9d
	jle	.LBB1_322
# %bb.65:
	mov	rax, qword ptr [rcx]
	mov	r10d, r9d
	cmp	r9d, 4
	jb	.LBB1_66
# %bb.111:
	lea	rcx, [rdx + 8*r10]
	cmp	rcx, r8
	jbe	.LBB1_162
# %bb.112:
	lea	rcx, [r8 + 8*r10]
	cmp	rcx, rdx
	jbe	.LBB1_162
.LBB1_66:
	xor	esi, esi
.LBB1_238:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB1_240
	.p2align	4, 0x90
.LBB1_239:                              # =>This Inner Loop Header: Depth=1
	mov	rcx, qword ptr [rdx + 8*rsi]
	add	rcx, rax
	mov	qword ptr [r8 + 8*rsi], rcx
	add	rsi, 1
	add	rdi, -1
	jne	.LBB1_239
.LBB1_240:
	cmp	r9, 3
	jb	.LBB1_322
	.p2align	4, 0x90
.LBB1_241:                              # =>This Inner Loop Header: Depth=1
	mov	rcx, qword ptr [rdx + 8*rsi]
	add	rcx, rax
	mov	qword ptr [r8 + 8*rsi], rcx
	mov	rcx, qword ptr [rdx + 8*rsi + 8]
	add	rcx, rax
	mov	qword ptr [r8 + 8*rsi + 8], rcx
	mov	rcx, qword ptr [rdx + 8*rsi + 16]
	add	rcx, rax
	mov	qword ptr [r8 + 8*rsi + 16], rcx
	mov	rcx, qword ptr [rdx + 8*rsi + 24]
	add	rcx, rax
	mov	qword ptr [r8 + 8*rsi + 24], rcx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB1_241
	jmp	.LBB1_322
.LBB1_67:
	test	r9d, r9d
	jle	.LBB1_322
# %bb.68:
	mov	rax, qword ptr [rcx]
	mov	r10d, r9d
	cmp	r9d, 4
	jb	.LBB1_69
# %bb.114:
	lea	rcx, [rdx + 8*r10]
	cmp	rcx, r8
	jbe	.LBB1_165
# %bb.115:
	lea	rcx, [r8 + 8*r10]
	cmp	rcx, rdx
	jbe	.LBB1_165
.LBB1_69:
	xor	esi, esi
.LBB1_246:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB1_248
	.p2align	4, 0x90
.LBB1_247:                              # =>This Inner Loop Header: Depth=1
	mov	rcx, qword ptr [rdx + 8*rsi]
	sub	rcx, rax
	mov	qword ptr [r8 + 8*rsi], rcx
	add	rsi, 1
	add	rdi, -1
	jne	.LBB1_247
.LBB1_248:
	cmp	r9, 3
	jb	.LBB1_322
	.p2align	4, 0x90
.LBB1_249:                              # =>This Inner Loop Header: Depth=1
	mov	rcx, qword ptr [rdx + 8*rsi]
	sub	rcx, rax
	mov	qword ptr [r8 + 8*rsi], rcx
	mov	rcx, qword ptr [rdx + 8*rsi + 8]
	sub	rcx, rax
	mov	qword ptr [r8 + 8*rsi + 8], rcx
	mov	rcx, qword ptr [rdx + 8*rsi + 16]
	sub	rcx, rax
	mov	qword ptr [r8 + 8*rsi + 16], rcx
	mov	rcx, qword ptr [rdx + 8*rsi + 24]
	sub	rcx, rax
	mov	qword ptr [r8 + 8*rsi + 24], rcx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB1_249
	jmp	.LBB1_322
.LBB1_70:
	test	r9d, r9d
	jle	.LBB1_322
# %bb.71:
	movss	xmm0, dword ptr [rcx]           # xmm0 = mem[0],zero,zero,zero
	mov	eax, r9d
	cmp	r9d, 8
	jb	.LBB1_72
# %bb.126:
	lea	rcx, [rdx + 4*rax]
	cmp	rcx, r8
	jbe	.LBB1_177
# %bb.127:
	lea	rcx, [r8 + 4*rax]
	cmp	rcx, rdx
	jbe	.LBB1_177
.LBB1_72:
	xor	ecx, ecx
.LBB1_302:
	mov	rsi, rcx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB1_304
	.p2align	4, 0x90
.LBB1_303:                              # =>This Inner Loop Header: Depth=1
	movss	xmm1, dword ptr [rdx + 4*rcx]   # xmm1 = mem[0],zero,zero,zero
	mulss	xmm1, xmm0
	movss	dword ptr [r8 + 4*rcx], xmm1
	add	rcx, 1
	add	rdi, -1
	jne	.LBB1_303
.LBB1_304:
	cmp	rsi, 3
	jb	.LBB1_322
	.p2align	4, 0x90
.LBB1_305:                              # =>This Inner Loop Header: Depth=1
	movss	xmm1, dword ptr [rdx + 4*rcx]   # xmm1 = mem[0],zero,zero,zero
	mulss	xmm1, xmm0
	movss	dword ptr [r8 + 4*rcx], xmm1
	movss	xmm1, dword ptr [rdx + 4*rcx + 4] # xmm1 = mem[0],zero,zero,zero
	mulss	xmm1, xmm0
	movss	dword ptr [r8 + 4*rcx + 4], xmm1
	movss	xmm1, dword ptr [rdx + 4*rcx + 8] # xmm1 = mem[0],zero,zero,zero
	mulss	xmm1, xmm0
	movss	dword ptr [r8 + 4*rcx + 8], xmm1
	movss	xmm1, dword ptr [rdx + 4*rcx + 12] # xmm1 = mem[0],zero,zero,zero
	mulss	xmm1, xmm0
	movss	dword ptr [r8 + 4*rcx + 12], xmm1
	add	rcx, 4
	cmp	rax, rcx
	jne	.LBB1_305
	jmp	.LBB1_322
.LBB1_73:
	test	r9d, r9d
	jle	.LBB1_322
# %bb.74:
	movss	xmm0, dword ptr [rcx]           # xmm0 = mem[0],zero,zero,zero
	mov	eax, r9d
	cmp	r9d, 8
	jb	.LBB1_75
# %bb.129:
	lea	rcx, [rdx + 4*rax]
	cmp	rcx, r8
	jbe	.LBB1_180
# %bb.130:
	lea	rcx, [r8 + 4*rax]
	cmp	rcx, rdx
	jbe	.LBB1_180
.LBB1_75:
	xor	ecx, ecx
.LBB1_310:
	mov	rsi, rcx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB1_312
	.p2align	4, 0x90
.LBB1_311:                              # =>This Inner Loop Header: Depth=1
	movss	xmm1, dword ptr [rdx + 4*rcx]   # xmm1 = mem[0],zero,zero,zero
	addss	xmm1, xmm0
	movss	dword ptr [r8 + 4*rcx], xmm1
	add	rcx, 1
	add	rdi, -1
	jne	.LBB1_311
.LBB1_312:
	cmp	rsi, 3
	jb	.LBB1_322
	.p2align	4, 0x90
.LBB1_313:                              # =>This Inner Loop Header: Depth=1
	movss	xmm1, dword ptr [rdx + 4*rcx]   # xmm1 = mem[0],zero,zero,zero
	addss	xmm1, xmm0
	movss	dword ptr [r8 + 4*rcx], xmm1
	movss	xmm1, dword ptr [rdx + 4*rcx + 4] # xmm1 = mem[0],zero,zero,zero
	addss	xmm1, xmm0
	movss	dword ptr [r8 + 4*rcx + 4], xmm1
	movss	xmm1, dword ptr [rdx + 4*rcx + 8] # xmm1 = mem[0],zero,zero,zero
	addss	xmm1, xmm0
	movss	dword ptr [r8 + 4*rcx + 8], xmm1
	movss	xmm1, dword ptr [rdx + 4*rcx + 12] # xmm1 = mem[0],zero,zero,zero
	addss	xmm1, xmm0
	movss	dword ptr [r8 + 4*rcx + 12], xmm1
	add	rcx, 4
	cmp	rax, rcx
	jne	.LBB1_313
	jmp	.LBB1_322
.LBB1_76:
	test	r9d, r9d
	jle	.LBB1_322
# %bb.77:
	movss	xmm0, dword ptr [rcx]           # xmm0 = mem[0],zero,zero,zero
	mov	eax, r9d
	cmp	r9d, 8
	jb	.LBB1_78
# %bb.132:
	lea	rcx, [rdx + 4*rax]
	cmp	rcx, r8
	jbe	.LBB1_183
# %bb.133:
	lea	rcx, [r8 + 4*rax]
	cmp	rcx, rdx
	jbe	.LBB1_183
.LBB1_78:
	xor	ecx, ecx
.LBB1_318:
	mov	rsi, rcx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB1_320
	.p2align	4, 0x90
.LBB1_319:                              # =>This Inner Loop Header: Depth=1
	movss	xmm1, dword ptr [rdx + 4*rcx]   # xmm1 = mem[0],zero,zero,zero
	subss	xmm1, xmm0
	movss	dword ptr [r8 + 4*rcx], xmm1
	add	rcx, 1
	add	rdi, -1
	jne	.LBB1_319
.LBB1_320:
	cmp	rsi, 3
	jb	.LBB1_322
	.p2align	4, 0x90
.LBB1_321:                              # =>This Inner Loop Header: Depth=1
	movss	xmm1, dword ptr [rdx + 4*rcx]   # xmm1 = mem[0],zero,zero,zero
	subss	xmm1, xmm0
	movss	dword ptr [r8 + 4*rcx], xmm1
	movss	xmm1, dword ptr [rdx + 4*rcx + 4] # xmm1 = mem[0],zero,zero,zero
	subss	xmm1, xmm0
	movss	dword ptr [r8 + 4*rcx + 4], xmm1
	movss	xmm1, dword ptr [rdx + 4*rcx + 8] # xmm1 = mem[0],zero,zero,zero
	subss	xmm1, xmm0
	movss	dword ptr [r8 + 4*rcx + 8], xmm1
	movss	xmm1, dword ptr [rdx + 4*rcx + 12] # xmm1 = mem[0],zero,zero,zero
	subss	xmm1, xmm0
	movss	dword ptr [r8 + 4*rcx + 12], xmm1
	add	rcx, 4
	cmp	rax, rcx
	jne	.LBB1_321
	jmp	.LBB1_322
.LBB1_106:
	and	esi, -4
	xor	edi, edi
	.p2align	4, 0x90
.LBB1_107:                              # =>This Inner Loop Header: Depth=1
	mov	rcx, qword ptr [rdx + 8*rdi]
	imul	rcx, rax
	mov	qword ptr [r8 + 8*rdi], rcx
	mov	rcx, qword ptr [rdx + 8*rdi + 8]
	imul	rcx, rax
	mov	qword ptr [r8 + 8*rdi + 8], rcx
	mov	rcx, qword ptr [rdx + 8*rdi + 16]
	imul	rcx, rax
	mov	qword ptr [r8 + 8*rdi + 16], rcx
	mov	rcx, qword ptr [rdx + 8*rdi + 24]
	imul	rcx, rax
	mov	qword ptr [r8 + 8*rdi + 24], rcx
	add	rdi, 4
	cmp	rsi, rdi
	jne	.LBB1_107
.LBB1_108:
	test	r9, r9
	je	.LBB1_322
# %bb.109:
	lea	rsi, [r8 + 8*rdi]
	lea	rdx, [rdx + 8*rdi]
	xor	edi, edi
	.p2align	4, 0x90
.LBB1_110:                              # =>This Inner Loop Header: Depth=1
	mov	rcx, qword ptr [rdx + 8*rdi]
	imul	rcx, rax
	mov	qword ptr [rsi + 8*rdi], rcx
	add	rdi, 1
	cmp	r9, rdi
	jne	.LBB1_110
.LBB1_322:
	mov	rsp, rbp
	pop	rbp
	ret
.LBB1_135:
	mov	esi, r10d
	and	esi, -8
	movd	xmm0, eax
	pshufd	xmm0, xmm0, 0                   # xmm0 = xmm0[0,0,0,0]
	lea	rcx, [rsi - 8]
	mov	r9, rcx
	shr	r9, 3
	add	r9, 1
	test	rcx, rcx
	je	.LBB1_186
# %bb.136:
	mov	rcx, r9
	and	rcx, -2
	neg	rcx
	xor	edi, edi
.LBB1_137:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 4*rdi + 16]
	pmulld	xmm1, xmm0
	pmulld	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 4*rdi], xmm1
	movdqu	xmmword ptr [r8 + 4*rdi + 16], xmm2
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 32]
	movdqu	xmm2, xmmword ptr [rdx + 4*rdi + 48]
	pmulld	xmm1, xmm0
	pmulld	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 4*rdi + 32], xmm1
	movdqu	xmmword ptr [r8 + 4*rdi + 48], xmm2
	add	rdi, 16
	add	rcx, 2
	jne	.LBB1_137
	jmp	.LBB1_187
.LBB1_138:
	mov	esi, r10d
	and	esi, -8
	movd	xmm0, eax
	pshufd	xmm0, xmm0, 0                   # xmm0 = xmm0[0,0,0,0]
	lea	rcx, [rsi - 8]
	mov	r9, rcx
	shr	r9, 3
	add	r9, 1
	test	rcx, rcx
	je	.LBB1_250
# %bb.139:
	mov	rcx, r9
	and	rcx, -2
	neg	rcx
	xor	edi, edi
.LBB1_140:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 4*rdi + 16]
	paddd	xmm1, xmm0
	paddd	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 4*rdi], xmm1
	movdqu	xmmword ptr [r8 + 4*rdi + 16], xmm2
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 32]
	movdqu	xmm2, xmmword ptr [rdx + 4*rdi + 48]
	paddd	xmm1, xmm0
	paddd	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 4*rdi + 32], xmm1
	movdqu	xmmword ptr [r8 + 4*rdi + 48], xmm2
	add	rdi, 16
	add	rcx, 2
	jne	.LBB1_140
	jmp	.LBB1_251
.LBB1_141:
	mov	esi, r10d
	and	esi, -8
	movd	xmm0, eax
	pshufd	xmm0, xmm0, 0                   # xmm0 = xmm0[0,0,0,0]
	lea	rcx, [rsi - 8]
	mov	r9, rcx
	shr	r9, 3
	add	r9, 1
	test	rcx, rcx
	je	.LBB1_194
# %bb.142:
	mov	rcx, r9
	and	rcx, -2
	neg	rcx
	xor	edi, edi
.LBB1_143:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 4*rdi + 16]
	psubd	xmm1, xmm0
	psubd	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 4*rdi], xmm1
	movdqu	xmmword ptr [r8 + 4*rdi + 16], xmm2
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 32]
	movdqu	xmm2, xmmword ptr [rdx + 4*rdi + 48]
	psubd	xmm1, xmm0
	psubd	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 4*rdi + 32], xmm1
	movdqu	xmmword ptr [r8 + 4*rdi + 48], xmm2
	add	rdi, 16
	add	rcx, 2
	jne	.LBB1_143
	jmp	.LBB1_195
.LBB1_144:
	mov	edi, r10d
	and	edi, -32
	movzx	eax, cl
	movd	xmm0, eax
	pxor	xmm1, xmm1
	pshufb	xmm0, xmm1
	lea	rax, [rdi - 32]
	mov	r9, rax
	shr	r9, 5
	add	r9, 1
	pmovzxbw	xmm1, xmm0                      # xmm1 = xmm0[0],zero,xmm0[1],zero,xmm0[2],zero,xmm0[3],zero,xmm0[4],zero,xmm0[5],zero,xmm0[6],zero,xmm0[7],zero
	test	rax, rax
	je	.LBB1_258
# %bb.145:
	mov	rsi, r9
	and	rsi, -2
	neg	rsi
	xor	eax, eax
	movdqa	xmm2, xmm0
	punpckhbw	xmm2, xmm2              # xmm2 = xmm2[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	movdqa	xmm3, xmmword ptr [rip + .LCPI1_0] # xmm3 = [255,255,255,255,255,255,255,255]
	movdqa	xmm4, xmm0
	punpckhbw	xmm4, xmm4              # xmm4 = xmm4[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
.LBB1_146:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm5, xmmword ptr [rdx + rax]
	movdqu	xmm6, xmmword ptr [rdx + rax + 16]
	pmovzxbw	xmm7, xmm5                      # xmm7 = xmm5[0],zero,xmm5[1],zero,xmm5[2],zero,xmm5[3],zero,xmm5[4],zero,xmm5[5],zero,xmm5[6],zero,xmm5[7],zero
	punpckhbw	xmm5, xmm5              # xmm5 = xmm5[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	pmullw	xmm5, xmm2
	pand	xmm5, xmm3
	pmullw	xmm7, xmm1
	pand	xmm7, xmm3
	packuswb	xmm7, xmm5
	pmovzxbw	xmm5, xmm6                      # xmm5 = xmm6[0],zero,xmm6[1],zero,xmm6[2],zero,xmm6[3],zero,xmm6[4],zero,xmm6[5],zero,xmm6[6],zero,xmm6[7],zero
	punpckhbw	xmm6, xmm6              # xmm6 = xmm6[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	pmullw	xmm6, xmm4
	pand	xmm6, xmm3
	pmullw	xmm5, xmm1
	pand	xmm5, xmm3
	packuswb	xmm5, xmm6
	movdqu	xmmword ptr [r8 + rax], xmm7
	movdqu	xmmword ptr [r8 + rax + 16], xmm5
	movdqu	xmm5, xmmword ptr [rdx + rax + 32]
	movdqu	xmm6, xmmword ptr [rdx + rax + 48]
	pmovzxbw	xmm7, xmm5                      # xmm7 = xmm5[0],zero,xmm5[1],zero,xmm5[2],zero,xmm5[3],zero,xmm5[4],zero,xmm5[5],zero,xmm5[6],zero,xmm5[7],zero
	punpckhbw	xmm5, xmm5              # xmm5 = xmm5[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	pmullw	xmm5, xmm2
	pand	xmm5, xmm3
	pmullw	xmm7, xmm1
	pand	xmm7, xmm3
	packuswb	xmm7, xmm5
	pmovzxbw	xmm5, xmm6                      # xmm5 = xmm6[0],zero,xmm6[1],zero,xmm6[2],zero,xmm6[3],zero,xmm6[4],zero,xmm6[5],zero,xmm6[6],zero,xmm6[7],zero
	punpckhbw	xmm6, xmm6              # xmm6 = xmm6[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	pmullw	xmm6, xmm4
	pand	xmm6, xmm3
	pmullw	xmm5, xmm1
	pand	xmm5, xmm3
	packuswb	xmm5, xmm6
	movdqu	xmmword ptr [r8 + rax + 32], xmm7
	movdqu	xmmword ptr [r8 + rax + 48], xmm5
	add	rax, 64
	add	rsi, 2
	jne	.LBB1_146
	jmp	.LBB1_259
.LBB1_147:
	mov	esi, r10d
	and	esi, -16
	movd	xmm0, eax
	pshuflw	xmm0, xmm0, 224                 # xmm0 = xmm0[0,0,2,3,4,5,6,7]
	pshufd	xmm0, xmm0, 0                   # xmm0 = xmm0[0,0,0,0]
	lea	rcx, [rsi - 16]
	mov	r9, rcx
	shr	r9, 4
	add	r9, 1
	test	rcx, rcx
	je	.LBB1_202
# %bb.148:
	mov	rcx, r9
	and	rcx, -2
	neg	rcx
	xor	edi, edi
.LBB1_149:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 2*rdi + 16]
	pmullw	xmm1, xmm0
	pmullw	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 2*rdi], xmm1
	movdqu	xmmword ptr [r8 + 2*rdi + 16], xmm2
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi + 32]
	movdqu	xmm2, xmmword ptr [rdx + 2*rdi + 48]
	pmullw	xmm1, xmm0
	pmullw	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 2*rdi + 32], xmm1
	movdqu	xmmword ptr [r8 + 2*rdi + 48], xmm2
	add	rdi, 32
	add	rcx, 2
	jne	.LBB1_149
	jmp	.LBB1_203
.LBB1_150:
	mov	esi, r10d
	and	esi, -32
	movzx	ecx, al
	movd	xmm0, ecx
	pxor	xmm1, xmm1
	pshufb	xmm0, xmm1
	lea	rcx, [rsi - 32]
	mov	r9, rcx
	shr	r9, 5
	add	r9, 1
	test	rcx, rcx
	je	.LBB1_266
# %bb.151:
	mov	rcx, r9
	and	rcx, -2
	neg	rcx
	xor	edi, edi
.LBB1_152:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rdx + rdi]
	movdqu	xmm2, xmmword ptr [rdx + rdi + 16]
	paddb	xmm1, xmm0
	paddb	xmm2, xmm0
	movdqu	xmmword ptr [r8 + rdi], xmm1
	movdqu	xmmword ptr [r8 + rdi + 16], xmm2
	movdqu	xmm1, xmmword ptr [rdx + rdi + 32]
	movdqu	xmm2, xmmword ptr [rdx + rdi + 48]
	paddb	xmm1, xmm0
	paddb	xmm2, xmm0
	movdqu	xmmword ptr [r8 + rdi + 32], xmm1
	movdqu	xmmword ptr [r8 + rdi + 48], xmm2
	add	rdi, 64
	add	rcx, 2
	jne	.LBB1_152
	jmp	.LBB1_267
.LBB1_153:
	mov	esi, r10d
	and	esi, -16
	movd	xmm0, eax
	pshuflw	xmm0, xmm0, 224                 # xmm0 = xmm0[0,0,2,3,4,5,6,7]
	pshufd	xmm0, xmm0, 0                   # xmm0 = xmm0[0,0,0,0]
	lea	rcx, [rsi - 16]
	mov	r9, rcx
	shr	r9, 4
	add	r9, 1
	test	rcx, rcx
	je	.LBB1_210
# %bb.154:
	mov	rcx, r9
	and	rcx, -2
	neg	rcx
	xor	edi, edi
.LBB1_155:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 2*rdi + 16]
	paddw	xmm1, xmm0
	paddw	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 2*rdi], xmm1
	movdqu	xmmword ptr [r8 + 2*rdi + 16], xmm2
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi + 32]
	movdqu	xmm2, xmmword ptr [rdx + 2*rdi + 48]
	paddw	xmm1, xmm0
	paddw	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 2*rdi + 32], xmm1
	movdqu	xmmword ptr [r8 + 2*rdi + 48], xmm2
	add	rdi, 32
	add	rcx, 2
	jne	.LBB1_155
	jmp	.LBB1_211
.LBB1_156:
	mov	esi, r10d
	and	esi, -32
	movzx	ecx, al
	movd	xmm0, ecx
	pxor	xmm1, xmm1
	pshufb	xmm0, xmm1
	lea	rcx, [rsi - 32]
	mov	r9, rcx
	shr	r9, 5
	add	r9, 1
	test	rcx, rcx
	je	.LBB1_218
# %bb.157:
	mov	rcx, r9
	and	rcx, -2
	neg	rcx
	xor	edi, edi
.LBB1_158:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rdx + rdi]
	movdqu	xmm2, xmmword ptr [rdx + rdi + 16]
	psubb	xmm1, xmm0
	psubb	xmm2, xmm0
	movdqu	xmmword ptr [r8 + rdi], xmm1
	movdqu	xmmword ptr [r8 + rdi + 16], xmm2
	movdqu	xmm1, xmmword ptr [rdx + rdi + 32]
	movdqu	xmm2, xmmword ptr [rdx + rdi + 48]
	psubb	xmm1, xmm0
	psubb	xmm2, xmm0
	movdqu	xmmword ptr [r8 + rdi + 32], xmm1
	movdqu	xmmword ptr [r8 + rdi + 48], xmm2
	add	rdi, 64
	add	rcx, 2
	jne	.LBB1_158
	jmp	.LBB1_219
.LBB1_159:
	mov	esi, r10d
	and	esi, -16
	movd	xmm0, eax
	pshuflw	xmm0, xmm0, 224                 # xmm0 = xmm0[0,0,2,3,4,5,6,7]
	pshufd	xmm0, xmm0, 0                   # xmm0 = xmm0[0,0,0,0]
	lea	rcx, [rsi - 16]
	mov	r9, rcx
	shr	r9, 4
	add	r9, 1
	test	rcx, rcx
	je	.LBB1_226
# %bb.160:
	mov	rcx, r9
	and	rcx, -2
	neg	rcx
	xor	edi, edi
.LBB1_161:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 2*rdi + 16]
	psubw	xmm1, xmm0
	psubw	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 2*rdi], xmm1
	movdqu	xmmword ptr [r8 + 2*rdi + 16], xmm2
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi + 32]
	movdqu	xmm2, xmmword ptr [rdx + 2*rdi + 48]
	psubw	xmm1, xmm0
	psubw	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 2*rdi + 32], xmm1
	movdqu	xmmword ptr [r8 + 2*rdi + 48], xmm2
	add	rdi, 32
	add	rcx, 2
	jne	.LBB1_161
	jmp	.LBB1_227
.LBB1_162:
	mov	esi, r10d
	and	esi, -4
	movq	xmm0, rax
	pshufd	xmm0, xmm0, 68                  # xmm0 = xmm0[0,1,0,1]
	lea	rcx, [rsi - 4]
	mov	r9, rcx
	shr	r9, 2
	add	r9, 1
	test	rcx, rcx
	je	.LBB1_234
# %bb.163:
	mov	rcx, r9
	and	rcx, -2
	neg	rcx
	xor	edi, edi
.LBB1_164:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 8*rdi + 16]
	paddq	xmm1, xmm0
	paddq	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 8*rdi], xmm1
	movdqu	xmmword ptr [r8 + 8*rdi + 16], xmm2
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 32]
	movdqu	xmm2, xmmword ptr [rdx + 8*rdi + 48]
	paddq	xmm1, xmm0
	paddq	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 8*rdi + 32], xmm1
	movdqu	xmmword ptr [r8 + 8*rdi + 48], xmm2
	add	rdi, 8
	add	rcx, 2
	jne	.LBB1_164
	jmp	.LBB1_235
.LBB1_165:
	mov	esi, r10d
	and	esi, -4
	movq	xmm0, rax
	pshufd	xmm0, xmm0, 68                  # xmm0 = xmm0[0,1,0,1]
	lea	rcx, [rsi - 4]
	mov	r9, rcx
	shr	r9, 2
	add	r9, 1
	test	rcx, rcx
	je	.LBB1_242
# %bb.166:
	mov	rcx, r9
	and	rcx, -2
	neg	rcx
	xor	edi, edi
.LBB1_167:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 8*rdi + 16]
	psubq	xmm1, xmm0
	psubq	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 8*rdi], xmm1
	movdqu	xmmword ptr [r8 + 8*rdi + 16], xmm2
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 32]
	movdqu	xmm2, xmmword ptr [rdx + 8*rdi + 48]
	psubq	xmm1, xmm0
	psubq	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 8*rdi + 32], xmm1
	movdqu	xmmword ptr [r8 + 8*rdi + 48], xmm2
	add	rdi, 8
	add	rcx, 2
	jne	.LBB1_167
	jmp	.LBB1_243
.LBB1_168:
	mov	ecx, eax
	and	ecx, -4
	movddup	xmm1, xmm0                      # xmm1 = xmm0[0,0]
	lea	rsi, [rcx - 4]
	mov	r9, rsi
	shr	r9, 2
	add	r9, 1
	test	rsi, rsi
	je	.LBB1_274
# %bb.169:
	mov	rsi, r9
	and	rsi, -2
	neg	rsi
	xor	edi, edi
.LBB1_170:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm2, xmmword ptr [rdx + 8*rdi]
	movupd	xmm3, xmmword ptr [rdx + 8*rdi + 16]
	mulpd	xmm2, xmm1
	mulpd	xmm3, xmm1
	movupd	xmmword ptr [r8 + 8*rdi], xmm2
	movupd	xmmword ptr [r8 + 8*rdi + 16], xmm3
	movupd	xmm2, xmmword ptr [rdx + 8*rdi + 32]
	movupd	xmm3, xmmword ptr [rdx + 8*rdi + 48]
	mulpd	xmm2, xmm1
	mulpd	xmm3, xmm1
	movupd	xmmword ptr [r8 + 8*rdi + 32], xmm2
	movupd	xmmword ptr [r8 + 8*rdi + 48], xmm3
	add	rdi, 8
	add	rsi, 2
	jne	.LBB1_170
	jmp	.LBB1_275
.LBB1_171:
	mov	ecx, eax
	and	ecx, -4
	movddup	xmm1, xmm0                      # xmm1 = xmm0[0,0]
	lea	rsi, [rcx - 4]
	mov	r9, rsi
	shr	r9, 2
	add	r9, 1
	test	rsi, rsi
	je	.LBB1_282
# %bb.172:
	mov	rsi, r9
	and	rsi, -2
	neg	rsi
	xor	edi, edi
.LBB1_173:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm2, xmmword ptr [rdx + 8*rdi]
	movupd	xmm3, xmmword ptr [rdx + 8*rdi + 16]
	addpd	xmm2, xmm1
	addpd	xmm3, xmm1
	movupd	xmmword ptr [r8 + 8*rdi], xmm2
	movupd	xmmword ptr [r8 + 8*rdi + 16], xmm3
	movupd	xmm2, xmmword ptr [rdx + 8*rdi + 32]
	movupd	xmm3, xmmword ptr [rdx + 8*rdi + 48]
	addpd	xmm2, xmm1
	addpd	xmm3, xmm1
	movupd	xmmword ptr [r8 + 8*rdi + 32], xmm2
	movupd	xmmword ptr [r8 + 8*rdi + 48], xmm3
	add	rdi, 8
	add	rsi, 2
	jne	.LBB1_173
	jmp	.LBB1_283
.LBB1_174:
	mov	ecx, eax
	and	ecx, -4
	movddup	xmm1, xmm0                      # xmm1 = xmm0[0,0]
	lea	rsi, [rcx - 4]
	mov	r9, rsi
	shr	r9, 2
	add	r9, 1
	test	rsi, rsi
	je	.LBB1_290
# %bb.175:
	mov	rsi, r9
	and	rsi, -2
	neg	rsi
	xor	edi, edi
.LBB1_176:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm2, xmmword ptr [rdx + 8*rdi]
	movupd	xmm3, xmmword ptr [rdx + 8*rdi + 16]
	subpd	xmm2, xmm1
	subpd	xmm3, xmm1
	movupd	xmmword ptr [r8 + 8*rdi], xmm2
	movupd	xmmword ptr [r8 + 8*rdi + 16], xmm3
	movupd	xmm2, xmmword ptr [rdx + 8*rdi + 32]
	movupd	xmm3, xmmword ptr [rdx + 8*rdi + 48]
	subpd	xmm2, xmm1
	subpd	xmm3, xmm1
	movupd	xmmword ptr [r8 + 8*rdi + 32], xmm2
	movupd	xmmword ptr [r8 + 8*rdi + 48], xmm3
	add	rdi, 8
	add	rsi, 2
	jne	.LBB1_176
	jmp	.LBB1_291
.LBB1_177:
	mov	ecx, eax
	and	ecx, -8
	movaps	xmm1, xmm0
	shufps	xmm1, xmm0, 0                   # xmm1 = xmm1[0,0],xmm0[0,0]
	lea	rsi, [rcx - 8]
	mov	r9, rsi
	shr	r9, 3
	add	r9, 1
	test	rsi, rsi
	je	.LBB1_298
# %bb.178:
	mov	rsi, r9
	and	rsi, -2
	neg	rsi
	xor	edi, edi
.LBB1_179:                              # =>This Inner Loop Header: Depth=1
	movups	xmm2, xmmword ptr [rdx + 4*rdi]
	movups	xmm3, xmmword ptr [rdx + 4*rdi + 16]
	mulps	xmm2, xmm1
	mulps	xmm3, xmm1
	movups	xmmword ptr [r8 + 4*rdi], xmm2
	movups	xmmword ptr [r8 + 4*rdi + 16], xmm3
	movups	xmm2, xmmword ptr [rdx + 4*rdi + 32]
	movups	xmm3, xmmword ptr [rdx + 4*rdi + 48]
	mulps	xmm2, xmm1
	mulps	xmm3, xmm1
	movups	xmmword ptr [r8 + 4*rdi + 32], xmm2
	movups	xmmword ptr [r8 + 4*rdi + 48], xmm3
	add	rdi, 16
	add	rsi, 2
	jne	.LBB1_179
	jmp	.LBB1_299
.LBB1_180:
	mov	ecx, eax
	and	ecx, -8
	movaps	xmm1, xmm0
	shufps	xmm1, xmm0, 0                   # xmm1 = xmm1[0,0],xmm0[0,0]
	lea	rsi, [rcx - 8]
	mov	r9, rsi
	shr	r9, 3
	add	r9, 1
	test	rsi, rsi
	je	.LBB1_306
# %bb.181:
	mov	rsi, r9
	and	rsi, -2
	neg	rsi
	xor	edi, edi
.LBB1_182:                              # =>This Inner Loop Header: Depth=1
	movups	xmm2, xmmword ptr [rdx + 4*rdi]
	movups	xmm3, xmmword ptr [rdx + 4*rdi + 16]
	addps	xmm2, xmm1
	addps	xmm3, xmm1
	movups	xmmword ptr [r8 + 4*rdi], xmm2
	movups	xmmword ptr [r8 + 4*rdi + 16], xmm3
	movups	xmm2, xmmword ptr [rdx + 4*rdi + 32]
	movups	xmm3, xmmword ptr [rdx + 4*rdi + 48]
	addps	xmm2, xmm1
	addps	xmm3, xmm1
	movups	xmmword ptr [r8 + 4*rdi + 32], xmm2
	movups	xmmword ptr [r8 + 4*rdi + 48], xmm3
	add	rdi, 16
	add	rsi, 2
	jne	.LBB1_182
	jmp	.LBB1_307
.LBB1_183:
	mov	ecx, eax
	and	ecx, -8
	movaps	xmm1, xmm0
	shufps	xmm1, xmm0, 0                   # xmm1 = xmm1[0,0],xmm0[0,0]
	lea	rsi, [rcx - 8]
	mov	r9, rsi
	shr	r9, 3
	add	r9, 1
	test	rsi, rsi
	je	.LBB1_314
# %bb.184:
	mov	rsi, r9
	and	rsi, -2
	neg	rsi
	xor	edi, edi
.LBB1_185:                              # =>This Inner Loop Header: Depth=1
	movups	xmm2, xmmword ptr [rdx + 4*rdi]
	movups	xmm3, xmmword ptr [rdx + 4*rdi + 16]
	subps	xmm2, xmm1
	subps	xmm3, xmm1
	movups	xmmword ptr [r8 + 4*rdi], xmm2
	movups	xmmword ptr [r8 + 4*rdi + 16], xmm3
	movups	xmm2, xmmword ptr [rdx + 4*rdi + 32]
	movups	xmm3, xmmword ptr [rdx + 4*rdi + 48]
	subps	xmm2, xmm1
	subps	xmm3, xmm1
	movups	xmmword ptr [r8 + 4*rdi + 32], xmm2
	movups	xmmword ptr [r8 + 4*rdi + 48], xmm3
	add	rdi, 16
	add	rsi, 2
	jne	.LBB1_185
	jmp	.LBB1_315
.LBB1_186:
	xor	edi, edi
.LBB1_187:
	test	r9b, 1
	je	.LBB1_189
# %bb.188:
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 4*rdi + 16]
	pmulld	xmm1, xmm0
	pmulld	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 4*rdi], xmm1
	movdqu	xmmword ptr [r8 + 4*rdi + 16], xmm2
.LBB1_189:
	cmp	rsi, r10
	je	.LBB1_322
	jmp	.LBB1_190
.LBB1_194:
	xor	edi, edi
.LBB1_195:
	test	r9b, 1
	je	.LBB1_197
# %bb.196:
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 4*rdi + 16]
	psubd	xmm1, xmm0
	psubd	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 4*rdi], xmm1
	movdqu	xmmword ptr [r8 + 4*rdi + 16], xmm2
.LBB1_197:
	cmp	rsi, r10
	je	.LBB1_322
	jmp	.LBB1_198
.LBB1_202:
	xor	edi, edi
.LBB1_203:
	test	r9b, 1
	je	.LBB1_205
# %bb.204:
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 2*rdi + 16]
	pmullw	xmm1, xmm0
	pmullw	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 2*rdi], xmm1
	movdqu	xmmword ptr [r8 + 2*rdi + 16], xmm2
.LBB1_205:
	cmp	rsi, r10
	je	.LBB1_322
	jmp	.LBB1_206
.LBB1_210:
	xor	edi, edi
.LBB1_211:
	test	r9b, 1
	je	.LBB1_213
# %bb.212:
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 2*rdi + 16]
	paddw	xmm1, xmm0
	paddw	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 2*rdi], xmm1
	movdqu	xmmword ptr [r8 + 2*rdi + 16], xmm2
.LBB1_213:
	cmp	rsi, r10
	je	.LBB1_322
	jmp	.LBB1_214
.LBB1_218:
	xor	edi, edi
.LBB1_219:
	test	r9b, 1
	je	.LBB1_221
# %bb.220:
	movdqu	xmm1, xmmword ptr [rdx + rdi]
	movdqu	xmm2, xmmword ptr [rdx + rdi + 16]
	psubb	xmm1, xmm0
	psubb	xmm2, xmm0
	movdqu	xmmword ptr [r8 + rdi], xmm1
	movdqu	xmmword ptr [r8 + rdi + 16], xmm2
.LBB1_221:
	cmp	rsi, r10
	je	.LBB1_322
	jmp	.LBB1_222
.LBB1_226:
	xor	edi, edi
.LBB1_227:
	test	r9b, 1
	je	.LBB1_229
# %bb.228:
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 2*rdi + 16]
	psubw	xmm1, xmm0
	psubw	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 2*rdi], xmm1
	movdqu	xmmword ptr [r8 + 2*rdi + 16], xmm2
.LBB1_229:
	cmp	rsi, r10
	je	.LBB1_322
	jmp	.LBB1_230
.LBB1_234:
	xor	edi, edi
.LBB1_235:
	test	r9b, 1
	je	.LBB1_237
# %bb.236:
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 8*rdi + 16]
	paddq	xmm1, xmm0
	paddq	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 8*rdi], xmm1
	movdqu	xmmword ptr [r8 + 8*rdi + 16], xmm2
.LBB1_237:
	cmp	rsi, r10
	je	.LBB1_322
	jmp	.LBB1_238
.LBB1_242:
	xor	edi, edi
.LBB1_243:
	test	r9b, 1
	je	.LBB1_245
# %bb.244:
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 8*rdi + 16]
	psubq	xmm1, xmm0
	psubq	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 8*rdi], xmm1
	movdqu	xmmword ptr [r8 + 8*rdi + 16], xmm2
.LBB1_245:
	cmp	rsi, r10
	je	.LBB1_322
	jmp	.LBB1_246
.LBB1_250:
	xor	edi, edi
.LBB1_251:
	test	r9b, 1
	je	.LBB1_253
# %bb.252:
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 4*rdi + 16]
	paddd	xmm1, xmm0
	paddd	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 4*rdi], xmm1
	movdqu	xmmword ptr [r8 + 4*rdi + 16], xmm2
.LBB1_253:
	cmp	rsi, r10
	je	.LBB1_322
	jmp	.LBB1_254
.LBB1_258:
	xor	eax, eax
.LBB1_259:
	test	r9b, 1
	je	.LBB1_261
# %bb.260:
	movdqu	xmm2, xmmword ptr [rdx + rax]
	movdqu	xmm3, xmmword ptr [rdx + rax + 16]
	movdqa	xmm4, xmm0
	punpckhbw	xmm4, xmm4              # xmm4 = xmm4[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	pmovzxbw	xmm5, xmm2                      # xmm5 = xmm2[0],zero,xmm2[1],zero,xmm2[2],zero,xmm2[3],zero,xmm2[4],zero,xmm2[5],zero,xmm2[6],zero,xmm2[7],zero
	punpckhbw	xmm2, xmm2              # xmm2 = xmm2[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	pmullw	xmm2, xmm4
	movdqa	xmm4, xmmword ptr [rip + .LCPI1_0] # xmm4 = [255,255,255,255,255,255,255,255]
	pand	xmm2, xmm4
	pmullw	xmm5, xmm1
	pand	xmm5, xmm4
	packuswb	xmm5, xmm2
	punpckhbw	xmm0, xmm0              # xmm0 = xmm0[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	pmovzxbw	xmm2, xmm3                      # xmm2 = xmm3[0],zero,xmm3[1],zero,xmm3[2],zero,xmm3[3],zero,xmm3[4],zero,xmm3[5],zero,xmm3[6],zero,xmm3[7],zero
	punpckhbw	xmm3, xmm3              # xmm3 = xmm3[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	pmullw	xmm3, xmm0
	pand	xmm3, xmm4
	pmullw	xmm2, xmm1
	pand	xmm2, xmm4
	packuswb	xmm2, xmm3
	movdqu	xmmword ptr [r8 + rax], xmm5
	movdqu	xmmword ptr [r8 + rax + 16], xmm2
.LBB1_261:
	cmp	rdi, r10
	je	.LBB1_322
	jmp	.LBB1_262
.LBB1_266:
	xor	edi, edi
.LBB1_267:
	test	r9b, 1
	je	.LBB1_269
# %bb.268:
	movdqu	xmm1, xmmword ptr [rdx + rdi]
	movdqu	xmm2, xmmword ptr [rdx + rdi + 16]
	paddb	xmm1, xmm0
	paddb	xmm2, xmm0
	movdqu	xmmword ptr [r8 + rdi], xmm1
	movdqu	xmmword ptr [r8 + rdi + 16], xmm2
.LBB1_269:
	cmp	rsi, r10
	je	.LBB1_322
	jmp	.LBB1_270
.LBB1_274:
	xor	edi, edi
.LBB1_275:
	test	r9b, 1
	je	.LBB1_277
# %bb.276:
	movupd	xmm2, xmmword ptr [rdx + 8*rdi]
	movupd	xmm3, xmmword ptr [rdx + 8*rdi + 16]
	mulpd	xmm2, xmm1
	mulpd	xmm3, xmm1
	movupd	xmmword ptr [r8 + 8*rdi], xmm2
	movupd	xmmword ptr [r8 + 8*rdi + 16], xmm3
.LBB1_277:
	cmp	rcx, rax
	je	.LBB1_322
	jmp	.LBB1_278
.LBB1_282:
	xor	edi, edi
.LBB1_283:
	test	r9b, 1
	je	.LBB1_285
# %bb.284:
	movupd	xmm2, xmmword ptr [rdx + 8*rdi]
	movupd	xmm3, xmmword ptr [rdx + 8*rdi + 16]
	addpd	xmm2, xmm1
	addpd	xmm3, xmm1
	movupd	xmmword ptr [r8 + 8*rdi], xmm2
	movupd	xmmword ptr [r8 + 8*rdi + 16], xmm3
.LBB1_285:
	cmp	rcx, rax
	je	.LBB1_322
	jmp	.LBB1_286
.LBB1_290:
	xor	edi, edi
.LBB1_291:
	test	r9b, 1
	je	.LBB1_293
# %bb.292:
	movupd	xmm2, xmmword ptr [rdx + 8*rdi]
	movupd	xmm3, xmmword ptr [rdx + 8*rdi + 16]
	subpd	xmm2, xmm1
	subpd	xmm3, xmm1
	movupd	xmmword ptr [r8 + 8*rdi], xmm2
	movupd	xmmword ptr [r8 + 8*rdi + 16], xmm3
.LBB1_293:
	cmp	rcx, rax
	je	.LBB1_322
	jmp	.LBB1_294
.LBB1_298:
	xor	edi, edi
.LBB1_299:
	test	r9b, 1
	je	.LBB1_301
# %bb.300:
	movups	xmm2, xmmword ptr [rdx + 4*rdi]
	movups	xmm3, xmmword ptr [rdx + 4*rdi + 16]
	mulps	xmm2, xmm1
	mulps	xmm3, xmm1
	movups	xmmword ptr [r8 + 4*rdi], xmm2
	movups	xmmword ptr [r8 + 4*rdi + 16], xmm3
.LBB1_301:
	cmp	rcx, rax
	je	.LBB1_322
	jmp	.LBB1_302
.LBB1_306:
	xor	edi, edi
.LBB1_307:
	test	r9b, 1
	je	.LBB1_309
# %bb.308:
	movups	xmm2, xmmword ptr [rdx + 4*rdi]
	movups	xmm3, xmmword ptr [rdx + 4*rdi + 16]
	addps	xmm2, xmm1
	addps	xmm3, xmm1
	movups	xmmword ptr [r8 + 4*rdi], xmm2
	movups	xmmword ptr [r8 + 4*rdi + 16], xmm3
.LBB1_309:
	cmp	rcx, rax
	je	.LBB1_322
	jmp	.LBB1_310
.LBB1_314:
	xor	edi, edi
.LBB1_315:
	test	r9b, 1
	je	.LBB1_317
# %bb.316:
	movups	xmm2, xmmword ptr [rdx + 4*rdi]
	movups	xmm3, xmmword ptr [rdx + 4*rdi + 16]
	subps	xmm2, xmm1
	subps	xmm3, xmm1
	movups	xmmword ptr [r8 + 4*rdi], xmm2
	movups	xmmword ptr [r8 + 4*rdi + 16], xmm3
.LBB1_317:
	cmp	rcx, rax
	je	.LBB1_322
	jmp	.LBB1_318
.Lfunc_end1:
	.size	arithmetic_arr_scalar_sse4, .Lfunc_end1-arithmetic_arr_scalar_sse4
                                        # -- End function
	.section	.rodata.cst16,"aM",@progbits,16
	.p2align	4                               # -- Begin function arithmetic_scalar_arr_sse4
.LCPI2_0:
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.text
	.globl	arithmetic_scalar_arr_sse4
	.p2align	4, 0x90
	.type	arithmetic_scalar_arr_sse4,@function
arithmetic_scalar_arr_sse4:             # @arithmetic_scalar_arr_sse4
# %bb.0:
	push	rbp
	mov	rbp, rsp
	and	rsp, -8
                                        # kill: def $esi killed $esi def $rsi
                                        # kill: def $edi killed $edi def $rdi
	cmp	sil, 23
	ja	.LBB2_322
# %bb.1:
	movzx	eax, sil
	mov	esi, 2097153
	bt	rsi, rax
	jb	.LBB2_11
# %bb.2:
	mov	esi, 4194306
	bt	rsi, rax
	jb	.LBB2_18
# %bb.3:
	mov	esi, 8388612
	bt	rsi, rax
	jae	.LBB2_322
# %bb.4:
	cmp	edi, 7
	jg	.LBB2_25
# %bb.5:
	lea	eax, [rdi - 2]
	cmp	eax, 2
	jb	.LBB2_43
# %bb.6:
	lea	eax, [rdi - 4]
	cmp	eax, 2
	jb	.LBB2_46
# %bb.7:
	add	edi, -6
	cmp	edi, 2
	jae	.LBB2_322
# %bb.8:
	test	r9d, r9d
	jle	.LBB2_322
# %bb.9:
	mov	eax, dword ptr [rdx]
	mov	r10d, r9d
	cmp	r9d, 8
	jb	.LBB2_10
# %bb.79:
	lea	rdx, [rcx + 4*r10]
	cmp	rdx, r8
	jbe	.LBB2_135
# %bb.80:
	lea	rdx, [r8 + 4*r10]
	cmp	rdx, rcx
	jbe	.LBB2_135
.LBB2_10:
	xor	esi, esi
.LBB2_190:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB2_192
	.p2align	4, 0x90
.LBB2_191:                              # =>This Inner Loop Header: Depth=1
	mov	edx, dword ptr [rcx + 4*rsi]
	imul	edx, eax
	mov	dword ptr [r8 + 4*rsi], edx
	add	rsi, 1
	add	rdi, -1
	jne	.LBB2_191
.LBB2_192:
	cmp	r9, 3
	jb	.LBB2_322
	.p2align	4, 0x90
.LBB2_193:                              # =>This Inner Loop Header: Depth=1
	mov	edx, dword ptr [rcx + 4*rsi]
	imul	edx, eax
	mov	dword ptr [r8 + 4*rsi], edx
	mov	edx, dword ptr [rcx + 4*rsi + 4]
	imul	edx, eax
	mov	dword ptr [r8 + 4*rsi + 4], edx
	mov	edx, dword ptr [rcx + 4*rsi + 8]
	imul	edx, eax
	mov	dword ptr [r8 + 4*rsi + 8], edx
	mov	edx, dword ptr [rcx + 4*rsi + 12]
	imul	edx, eax
	mov	dword ptr [r8 + 4*rsi + 12], edx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB2_193
	jmp	.LBB2_322
.LBB2_11:
	cmp	edi, 7
	jg	.LBB2_31
# %bb.12:
	lea	eax, [rdi - 2]
	cmp	eax, 2
	jb	.LBB2_49
# %bb.13:
	lea	eax, [rdi - 4]
	cmp	eax, 2
	jb	.LBB2_52
# %bb.14:
	add	edi, -6
	cmp	edi, 2
	jae	.LBB2_322
# %bb.15:
	test	r9d, r9d
	jle	.LBB2_322
# %bb.16:
	mov	eax, dword ptr [rdx]
	mov	r10d, r9d
	cmp	r9d, 8
	jb	.LBB2_17
# %bb.82:
	lea	rdx, [rcx + 4*r10]
	cmp	rdx, r8
	jbe	.LBB2_138
# %bb.83:
	lea	rdx, [r8 + 4*r10]
	cmp	rdx, rcx
	jbe	.LBB2_138
.LBB2_17:
	xor	esi, esi
.LBB2_254:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB2_256
	.p2align	4, 0x90
.LBB2_255:                              # =>This Inner Loop Header: Depth=1
	mov	edx, dword ptr [rcx + 4*rsi]
	add	edx, eax
	mov	dword ptr [r8 + 4*rsi], edx
	add	rsi, 1
	add	rdi, -1
	jne	.LBB2_255
.LBB2_256:
	cmp	r9, 3
	jb	.LBB2_322
	.p2align	4, 0x90
.LBB2_257:                              # =>This Inner Loop Header: Depth=1
	mov	edx, dword ptr [rcx + 4*rsi]
	add	edx, eax
	mov	dword ptr [r8 + 4*rsi], edx
	mov	edx, dword ptr [rcx + 4*rsi + 4]
	add	edx, eax
	mov	dword ptr [r8 + 4*rsi + 4], edx
	mov	edx, dword ptr [rcx + 4*rsi + 8]
	add	edx, eax
	mov	dword ptr [r8 + 4*rsi + 8], edx
	mov	edx, dword ptr [rcx + 4*rsi + 12]
	add	edx, eax
	mov	dword ptr [r8 + 4*rsi + 12], edx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB2_257
	jmp	.LBB2_322
.LBB2_18:
	cmp	edi, 7
	jg	.LBB2_37
# %bb.19:
	lea	eax, [rdi - 2]
	cmp	eax, 2
	jb	.LBB2_55
# %bb.20:
	lea	eax, [rdi - 4]
	cmp	eax, 2
	jb	.LBB2_58
# %bb.21:
	add	edi, -6
	cmp	edi, 2
	jae	.LBB2_322
# %bb.22:
	test	r9d, r9d
	jle	.LBB2_322
# %bb.23:
	mov	r11d, dword ptr [rdx]
	mov	r10d, r9d
	cmp	r9d, 8
	jb	.LBB2_24
# %bb.85:
	lea	rdx, [rcx + 4*r10]
	cmp	rdx, r8
	jbe	.LBB2_141
# %bb.86:
	lea	rdx, [r8 + 4*r10]
	cmp	rdx, rcx
	jbe	.LBB2_141
.LBB2_24:
	xor	esi, esi
.LBB2_198:
	mov	rdx, rsi
	not	rdx
	add	rdx, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB2_200
	.p2align	4, 0x90
.LBB2_199:                              # =>This Inner Loop Header: Depth=1
	mov	eax, r11d
	sub	eax, dword ptr [rcx + 4*rsi]
	mov	dword ptr [r8 + 4*rsi], eax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB2_199
.LBB2_200:
	cmp	rdx, 3
	jb	.LBB2_322
	.p2align	4, 0x90
.LBB2_201:                              # =>This Inner Loop Header: Depth=1
	mov	eax, r11d
	sub	eax, dword ptr [rcx + 4*rsi]
	mov	dword ptr [r8 + 4*rsi], eax
	mov	eax, r11d
	sub	eax, dword ptr [rcx + 4*rsi + 4]
	mov	dword ptr [r8 + 4*rsi + 4], eax
	mov	eax, r11d
	sub	eax, dword ptr [rcx + 4*rsi + 8]
	mov	dword ptr [r8 + 4*rsi + 8], eax
	mov	eax, r11d
	sub	eax, dword ptr [rcx + 4*rsi + 12]
	mov	dword ptr [r8 + 4*rsi + 12], eax
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB2_201
	jmp	.LBB2_322
.LBB2_25:
	lea	eax, [rdi - 8]
	cmp	eax, 2
	jb	.LBB2_61
# %bb.26:
	cmp	edi, 11
	je	.LBB2_70
# %bb.27:
	cmp	edi, 12
	jne	.LBB2_322
# %bb.28:
	test	r9d, r9d
	jle	.LBB2_322
# %bb.29:
	movsd	xmm0, qword ptr [rdx]           # xmm0 = mem[0],zero
	mov	eax, r9d
	cmp	r9d, 4
	jb	.LBB2_30
# %bb.117:
	lea	rdx, [rcx + 8*rax]
	cmp	rdx, r8
	jbe	.LBB2_168
# %bb.118:
	lea	rdx, [r8 + 8*rax]
	cmp	rdx, rcx
	jbe	.LBB2_168
.LBB2_30:
	xor	edx, edx
.LBB2_278:
	mov	rsi, rdx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB2_280
	.p2align	4, 0x90
.LBB2_279:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm1, qword ptr [rcx + 8*rdx]   # xmm1 = mem[0],zero
	mulsd	xmm1, xmm0
	movsd	qword ptr [r8 + 8*rdx], xmm1
	add	rdx, 1
	add	rdi, -1
	jne	.LBB2_279
.LBB2_280:
	cmp	rsi, 3
	jb	.LBB2_322
	.p2align	4, 0x90
.LBB2_281:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm1, qword ptr [rcx + 8*rdx]   # xmm1 = mem[0],zero
	mulsd	xmm1, xmm0
	movsd	qword ptr [r8 + 8*rdx], xmm1
	movsd	xmm1, qword ptr [rcx + 8*rdx + 8] # xmm1 = mem[0],zero
	mulsd	xmm1, xmm0
	movsd	qword ptr [r8 + 8*rdx + 8], xmm1
	movsd	xmm1, qword ptr [rcx + 8*rdx + 16] # xmm1 = mem[0],zero
	mulsd	xmm1, xmm0
	movsd	qword ptr [r8 + 8*rdx + 16], xmm1
	movsd	xmm1, qword ptr [rcx + 8*rdx + 24] # xmm1 = mem[0],zero
	mulsd	xmm1, xmm0
	movsd	qword ptr [r8 + 8*rdx + 24], xmm1
	add	rdx, 4
	cmp	rax, rdx
	jne	.LBB2_281
	jmp	.LBB2_322
.LBB2_31:
	lea	eax, [rdi - 8]
	cmp	eax, 2
	jb	.LBB2_64
# %bb.32:
	cmp	edi, 11
	je	.LBB2_73
# %bb.33:
	cmp	edi, 12
	jne	.LBB2_322
# %bb.34:
	test	r9d, r9d
	jle	.LBB2_322
# %bb.35:
	movsd	xmm0, qword ptr [rdx]           # xmm0 = mem[0],zero
	mov	eax, r9d
	cmp	r9d, 4
	jb	.LBB2_36
# %bb.120:
	lea	rdx, [rcx + 8*rax]
	cmp	rdx, r8
	jbe	.LBB2_171
# %bb.121:
	lea	rdx, [r8 + 8*rax]
	cmp	rdx, rcx
	jbe	.LBB2_171
.LBB2_36:
	xor	edx, edx
.LBB2_286:
	mov	rsi, rdx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB2_288
	.p2align	4, 0x90
.LBB2_287:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm1, qword ptr [rcx + 8*rdx]   # xmm1 = mem[0],zero
	addsd	xmm1, xmm0
	movsd	qword ptr [r8 + 8*rdx], xmm1
	add	rdx, 1
	add	rdi, -1
	jne	.LBB2_287
.LBB2_288:
	cmp	rsi, 3
	jb	.LBB2_322
	.p2align	4, 0x90
.LBB2_289:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm1, qword ptr [rcx + 8*rdx]   # xmm1 = mem[0],zero
	addsd	xmm1, xmm0
	movsd	qword ptr [r8 + 8*rdx], xmm1
	movsd	xmm1, qword ptr [rcx + 8*rdx + 8] # xmm1 = mem[0],zero
	addsd	xmm1, xmm0
	movsd	qword ptr [r8 + 8*rdx + 8], xmm1
	movsd	xmm1, qword ptr [rcx + 8*rdx + 16] # xmm1 = mem[0],zero
	addsd	xmm1, xmm0
	movsd	qword ptr [r8 + 8*rdx + 16], xmm1
	movsd	xmm1, qword ptr [rcx + 8*rdx + 24] # xmm1 = mem[0],zero
	addsd	xmm1, xmm0
	movsd	qword ptr [r8 + 8*rdx + 24], xmm1
	add	rdx, 4
	cmp	rax, rdx
	jne	.LBB2_289
	jmp	.LBB2_322
.LBB2_37:
	lea	eax, [rdi - 8]
	cmp	eax, 2
	jb	.LBB2_67
# %bb.38:
	cmp	edi, 11
	je	.LBB2_76
# %bb.39:
	cmp	edi, 12
	jne	.LBB2_322
# %bb.40:
	test	r9d, r9d
	jle	.LBB2_322
# %bb.41:
	movsd	xmm0, qword ptr [rdx]           # xmm0 = mem[0],zero
	mov	eax, r9d
	cmp	r9d, 4
	jb	.LBB2_42
# %bb.123:
	lea	rdx, [rcx + 8*rax]
	cmp	rdx, r8
	jbe	.LBB2_174
# %bb.124:
	lea	rdx, [r8 + 8*rax]
	cmp	rdx, rcx
	jbe	.LBB2_174
.LBB2_42:
	xor	edx, edx
.LBB2_294:
	mov	rsi, rdx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB2_296
	.p2align	4, 0x90
.LBB2_295:                              # =>This Inner Loop Header: Depth=1
	movapd	xmm1, xmm0
	subsd	xmm1, qword ptr [rcx + 8*rdx]
	movsd	qword ptr [r8 + 8*rdx], xmm1
	add	rdx, 1
	add	rdi, -1
	jne	.LBB2_295
.LBB2_296:
	cmp	rsi, 3
	jb	.LBB2_322
	.p2align	4, 0x90
.LBB2_297:                              # =>This Inner Loop Header: Depth=1
	movapd	xmm1, xmm0
	subsd	xmm1, qword ptr [rcx + 8*rdx]
	movsd	qword ptr [r8 + 8*rdx], xmm1
	movapd	xmm1, xmm0
	subsd	xmm1, qword ptr [rcx + 8*rdx + 8]
	movsd	qword ptr [r8 + 8*rdx + 8], xmm1
	movapd	xmm1, xmm0
	subsd	xmm1, qword ptr [rcx + 8*rdx + 16]
	movsd	qword ptr [r8 + 8*rdx + 16], xmm1
	movapd	xmm1, xmm0
	subsd	xmm1, qword ptr [rcx + 8*rdx + 24]
	movsd	qword ptr [r8 + 8*rdx + 24], xmm1
	add	rdx, 4
	cmp	rax, rdx
	jne	.LBB2_297
	jmp	.LBB2_322
.LBB2_43:
	test	r9d, r9d
	jle	.LBB2_322
# %bb.44:
	mov	dl, byte ptr [rdx]
	mov	r10d, r9d
	cmp	r9d, 32
	jb	.LBB2_45
# %bb.88:
	lea	rax, [rcx + r10]
	cmp	rax, r8
	jbe	.LBB2_144
# %bb.89:
	lea	rax, [r8 + r10]
	cmp	rax, rcx
	jbe	.LBB2_144
.LBB2_45:
	xor	edi, edi
.LBB2_262:
	mov	r9, rdi
	not	r9
	add	r9, r10
	mov	rsi, r10
	and	rsi, 3
	je	.LBB2_264
	.p2align	4, 0x90
.LBB2_263:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rcx + rdi]
	mul	dl
	mov	byte ptr [r8 + rdi], al
	add	rdi, 1
	add	rsi, -1
	jne	.LBB2_263
.LBB2_264:
	cmp	r9, 3
	jb	.LBB2_322
	.p2align	4, 0x90
.LBB2_265:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rcx + rdi]
	mul	dl
	mov	byte ptr [r8 + rdi], al
	movzx	eax, byte ptr [rcx + rdi + 1]
	mul	dl
	mov	byte ptr [r8 + rdi + 1], al
	movzx	eax, byte ptr [rcx + rdi + 2]
	mul	dl
	mov	byte ptr [r8 + rdi + 2], al
	movzx	eax, byte ptr [rcx + rdi + 3]
	mul	dl
	mov	byte ptr [r8 + rdi + 3], al
	add	rdi, 4
	cmp	r10, rdi
	jne	.LBB2_265
	jmp	.LBB2_322
.LBB2_46:
	test	r9d, r9d
	jle	.LBB2_322
# %bb.47:
	movzx	eax, word ptr [rdx]
	mov	r10d, r9d
	cmp	r9d, 16
	jb	.LBB2_48
# %bb.91:
	lea	rdx, [rcx + 2*r10]
	cmp	rdx, r8
	jbe	.LBB2_147
# %bb.92:
	lea	rdx, [r8 + 2*r10]
	cmp	rdx, rcx
	jbe	.LBB2_147
.LBB2_48:
	xor	esi, esi
.LBB2_206:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB2_208
	.p2align	4, 0x90
.LBB2_207:                              # =>This Inner Loop Header: Depth=1
	movzx	edx, word ptr [rcx + 2*rsi]
	imul	dx, ax
	mov	word ptr [r8 + 2*rsi], dx
	add	rsi, 1
	add	rdi, -1
	jne	.LBB2_207
.LBB2_208:
	cmp	r9, 3
	jb	.LBB2_322
	.p2align	4, 0x90
.LBB2_209:                              # =>This Inner Loop Header: Depth=1
	movzx	edx, word ptr [rcx + 2*rsi]
	imul	dx, ax
	mov	word ptr [r8 + 2*rsi], dx
	movzx	edx, word ptr [rcx + 2*rsi + 2]
	imul	dx, ax
	mov	word ptr [r8 + 2*rsi + 2], dx
	movzx	edx, word ptr [rcx + 2*rsi + 4]
	imul	dx, ax
	mov	word ptr [r8 + 2*rsi + 4], dx
	movzx	edx, word ptr [rcx + 2*rsi + 6]
	imul	dx, ax
	mov	word ptr [r8 + 2*rsi + 6], dx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB2_209
	jmp	.LBB2_322
.LBB2_49:
	test	r9d, r9d
	jle	.LBB2_322
# %bb.50:
	mov	al, byte ptr [rdx]
	mov	r10d, r9d
	cmp	r9d, 32
	jb	.LBB2_51
# %bb.94:
	lea	rdx, [rcx + r10]
	cmp	rdx, r8
	jbe	.LBB2_150
# %bb.95:
	lea	rdx, [r8 + r10]
	cmp	rdx, rcx
	jbe	.LBB2_150
.LBB2_51:
	xor	esi, esi
.LBB2_270:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB2_272
	.p2align	4, 0x90
.LBB2_271:                              # =>This Inner Loop Header: Depth=1
	movzx	edx, byte ptr [rcx + rsi]
	add	dl, al
	mov	byte ptr [r8 + rsi], dl
	add	rsi, 1
	add	rdi, -1
	jne	.LBB2_271
.LBB2_272:
	cmp	r9, 3
	jb	.LBB2_322
	.p2align	4, 0x90
.LBB2_273:                              # =>This Inner Loop Header: Depth=1
	movzx	edx, byte ptr [rcx + rsi]
	add	dl, al
	mov	byte ptr [r8 + rsi], dl
	movzx	edx, byte ptr [rcx + rsi + 1]
	add	dl, al
	mov	byte ptr [r8 + rsi + 1], dl
	movzx	edx, byte ptr [rcx + rsi + 2]
	add	dl, al
	mov	byte ptr [r8 + rsi + 2], dl
	movzx	edx, byte ptr [rcx + rsi + 3]
	add	dl, al
	mov	byte ptr [r8 + rsi + 3], dl
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB2_273
	jmp	.LBB2_322
.LBB2_52:
	test	r9d, r9d
	jle	.LBB2_322
# %bb.53:
	movzx	eax, word ptr [rdx]
	mov	r10d, r9d
	cmp	r9d, 16
	jb	.LBB2_54
# %bb.97:
	lea	rdx, [rcx + 2*r10]
	cmp	rdx, r8
	jbe	.LBB2_153
# %bb.98:
	lea	rdx, [r8 + 2*r10]
	cmp	rdx, rcx
	jbe	.LBB2_153
.LBB2_54:
	xor	esi, esi
.LBB2_214:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB2_216
	.p2align	4, 0x90
.LBB2_215:                              # =>This Inner Loop Header: Depth=1
	movzx	edx, word ptr [rcx + 2*rsi]
	add	dx, ax
	mov	word ptr [r8 + 2*rsi], dx
	add	rsi, 1
	add	rdi, -1
	jne	.LBB2_215
.LBB2_216:
	cmp	r9, 3
	jb	.LBB2_322
	.p2align	4, 0x90
.LBB2_217:                              # =>This Inner Loop Header: Depth=1
	movzx	edx, word ptr [rcx + 2*rsi]
	add	dx, ax
	mov	word ptr [r8 + 2*rsi], dx
	movzx	edx, word ptr [rcx + 2*rsi + 2]
	add	dx, ax
	mov	word ptr [r8 + 2*rsi + 2], dx
	movzx	edx, word ptr [rcx + 2*rsi + 4]
	add	dx, ax
	mov	word ptr [r8 + 2*rsi + 4], dx
	movzx	edx, word ptr [rcx + 2*rsi + 6]
	add	dx, ax
	mov	word ptr [r8 + 2*rsi + 6], dx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB2_217
	jmp	.LBB2_322
.LBB2_55:
	test	r9d, r9d
	jle	.LBB2_322
# %bb.56:
	mov	r11b, byte ptr [rdx]
	mov	r10d, r9d
	cmp	r9d, 32
	jb	.LBB2_57
# %bb.100:
	lea	rdx, [rcx + r10]
	cmp	rdx, r8
	jbe	.LBB2_156
# %bb.101:
	lea	rdx, [r8 + r10]
	cmp	rdx, rcx
	jbe	.LBB2_156
.LBB2_57:
	xor	esi, esi
.LBB2_222:
	mov	rdx, rsi
	not	rdx
	add	rdx, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB2_224
	.p2align	4, 0x90
.LBB2_223:                              # =>This Inner Loop Header: Depth=1
	mov	eax, r11d
	sub	al, byte ptr [rcx + rsi]
	mov	byte ptr [r8 + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB2_223
.LBB2_224:
	cmp	rdx, 3
	jb	.LBB2_322
	.p2align	4, 0x90
.LBB2_225:                              # =>This Inner Loop Header: Depth=1
	mov	eax, r11d
	sub	al, byte ptr [rcx + rsi]
	mov	byte ptr [r8 + rsi], al
	mov	eax, r11d
	sub	al, byte ptr [rcx + rsi + 1]
	mov	byte ptr [r8 + rsi + 1], al
	mov	eax, r11d
	sub	al, byte ptr [rcx + rsi + 2]
	mov	byte ptr [r8 + rsi + 2], al
	mov	eax, r11d
	sub	al, byte ptr [rcx + rsi + 3]
	mov	byte ptr [r8 + rsi + 3], al
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB2_225
	jmp	.LBB2_322
.LBB2_58:
	test	r9d, r9d
	jle	.LBB2_322
# %bb.59:
	movzx	eax, word ptr [rdx]
	mov	r10d, r9d
	cmp	r9d, 16
	jb	.LBB2_60
# %bb.103:
	lea	rdx, [rcx + 2*r10]
	cmp	rdx, r8
	jbe	.LBB2_159
# %bb.104:
	lea	rdx, [r8 + 2*r10]
	cmp	rdx, rcx
	jbe	.LBB2_159
.LBB2_60:
	xor	esi, esi
.LBB2_230:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB2_232
	.p2align	4, 0x90
.LBB2_231:                              # =>This Inner Loop Header: Depth=1
	mov	edx, eax
	sub	dx, word ptr [rcx + 2*rsi]
	mov	word ptr [r8 + 2*rsi], dx
	add	rsi, 1
	add	rdi, -1
	jne	.LBB2_231
.LBB2_232:
	cmp	r9, 3
	jb	.LBB2_322
	.p2align	4, 0x90
.LBB2_233:                              # =>This Inner Loop Header: Depth=1
	mov	edx, eax
	sub	dx, word ptr [rcx + 2*rsi]
	mov	word ptr [r8 + 2*rsi], dx
	mov	edx, eax
	sub	dx, word ptr [rcx + 2*rsi + 2]
	mov	word ptr [r8 + 2*rsi + 2], dx
	mov	edx, eax
	sub	dx, word ptr [rcx + 2*rsi + 4]
	mov	word ptr [r8 + 2*rsi + 4], dx
	mov	edx, eax
	sub	dx, word ptr [rcx + 2*rsi + 6]
	mov	word ptr [r8 + 2*rsi + 6], dx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB2_233
	jmp	.LBB2_322
.LBB2_61:
	test	r9d, r9d
	jle	.LBB2_322
# %bb.62:
	mov	rax, qword ptr [rdx]
	mov	esi, r9d
	lea	rdi, [rsi - 1]
	mov	r9d, esi
	and	r9d, 3
	cmp	rdi, 3
	jae	.LBB2_106
# %bb.63:
	xor	edi, edi
	jmp	.LBB2_108
.LBB2_64:
	test	r9d, r9d
	jle	.LBB2_322
# %bb.65:
	mov	rax, qword ptr [rdx]
	mov	r10d, r9d
	cmp	r9d, 4
	jb	.LBB2_66
# %bb.111:
	lea	rdx, [rcx + 8*r10]
	cmp	rdx, r8
	jbe	.LBB2_162
# %bb.112:
	lea	rdx, [r8 + 8*r10]
	cmp	rdx, rcx
	jbe	.LBB2_162
.LBB2_66:
	xor	esi, esi
.LBB2_238:
	mov	r9, rsi
	not	r9
	add	r9, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB2_240
	.p2align	4, 0x90
.LBB2_239:                              # =>This Inner Loop Header: Depth=1
	mov	rdx, qword ptr [rcx + 8*rsi]
	add	rdx, rax
	mov	qword ptr [r8 + 8*rsi], rdx
	add	rsi, 1
	add	rdi, -1
	jne	.LBB2_239
.LBB2_240:
	cmp	r9, 3
	jb	.LBB2_322
	.p2align	4, 0x90
.LBB2_241:                              # =>This Inner Loop Header: Depth=1
	mov	rdx, qword ptr [rcx + 8*rsi]
	add	rdx, rax
	mov	qword ptr [r8 + 8*rsi], rdx
	mov	rdx, qword ptr [rcx + 8*rsi + 8]
	add	rdx, rax
	mov	qword ptr [r8 + 8*rsi + 8], rdx
	mov	rdx, qword ptr [rcx + 8*rsi + 16]
	add	rdx, rax
	mov	qword ptr [r8 + 8*rsi + 16], rdx
	mov	rdx, qword ptr [rcx + 8*rsi + 24]
	add	rdx, rax
	mov	qword ptr [r8 + 8*rsi + 24], rdx
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB2_241
	jmp	.LBB2_322
.LBB2_67:
	test	r9d, r9d
	jle	.LBB2_322
# %bb.68:
	mov	r11, qword ptr [rdx]
	mov	r10d, r9d
	cmp	r9d, 4
	jb	.LBB2_69
# %bb.114:
	lea	rdx, [rcx + 8*r10]
	cmp	rdx, r8
	jbe	.LBB2_165
# %bb.115:
	lea	rdx, [r8 + 8*r10]
	cmp	rdx, rcx
	jbe	.LBB2_165
.LBB2_69:
	xor	esi, esi
.LBB2_246:
	mov	rdx, rsi
	not	rdx
	add	rdx, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB2_248
	.p2align	4, 0x90
.LBB2_247:                              # =>This Inner Loop Header: Depth=1
	mov	rax, r11
	sub	rax, qword ptr [rcx + 8*rsi]
	mov	qword ptr [r8 + 8*rsi], rax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB2_247
.LBB2_248:
	cmp	rdx, 3
	jb	.LBB2_322
	.p2align	4, 0x90
.LBB2_249:                              # =>This Inner Loop Header: Depth=1
	mov	rax, r11
	sub	rax, qword ptr [rcx + 8*rsi]
	mov	qword ptr [r8 + 8*rsi], rax
	mov	rax, r11
	sub	rax, qword ptr [rcx + 8*rsi + 8]
	mov	qword ptr [r8 + 8*rsi + 8], rax
	mov	rax, r11
	sub	rax, qword ptr [rcx + 8*rsi + 16]
	mov	qword ptr [r8 + 8*rsi + 16], rax
	mov	rax, r11
	sub	rax, qword ptr [rcx + 8*rsi + 24]
	mov	qword ptr [r8 + 8*rsi + 24], rax
	add	rsi, 4
	cmp	r10, rsi
	jne	.LBB2_249
	jmp	.LBB2_322
.LBB2_70:
	test	r9d, r9d
	jle	.LBB2_322
# %bb.71:
	movss	xmm0, dword ptr [rdx]           # xmm0 = mem[0],zero,zero,zero
	mov	eax, r9d
	cmp	r9d, 8
	jb	.LBB2_72
# %bb.126:
	lea	rdx, [rcx + 4*rax]
	cmp	rdx, r8
	jbe	.LBB2_177
# %bb.127:
	lea	rdx, [r8 + 4*rax]
	cmp	rdx, rcx
	jbe	.LBB2_177
.LBB2_72:
	xor	edx, edx
.LBB2_302:
	mov	rsi, rdx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB2_304
	.p2align	4, 0x90
.LBB2_303:                              # =>This Inner Loop Header: Depth=1
	movss	xmm1, dword ptr [rcx + 4*rdx]   # xmm1 = mem[0],zero,zero,zero
	mulss	xmm1, xmm0
	movss	dword ptr [r8 + 4*rdx], xmm1
	add	rdx, 1
	add	rdi, -1
	jne	.LBB2_303
.LBB2_304:
	cmp	rsi, 3
	jb	.LBB2_322
	.p2align	4, 0x90
.LBB2_305:                              # =>This Inner Loop Header: Depth=1
	movss	xmm1, dword ptr [rcx + 4*rdx]   # xmm1 = mem[0],zero,zero,zero
	mulss	xmm1, xmm0
	movss	dword ptr [r8 + 4*rdx], xmm1
	movss	xmm1, dword ptr [rcx + 4*rdx + 4] # xmm1 = mem[0],zero,zero,zero
	mulss	xmm1, xmm0
	movss	dword ptr [r8 + 4*rdx + 4], xmm1
	movss	xmm1, dword ptr [rcx + 4*rdx + 8] # xmm1 = mem[0],zero,zero,zero
	mulss	xmm1, xmm0
	movss	dword ptr [r8 + 4*rdx + 8], xmm1
	movss	xmm1, dword ptr [rcx + 4*rdx + 12] # xmm1 = mem[0],zero,zero,zero
	mulss	xmm1, xmm0
	movss	dword ptr [r8 + 4*rdx + 12], xmm1
	add	rdx, 4
	cmp	rax, rdx
	jne	.LBB2_305
	jmp	.LBB2_322
.LBB2_73:
	test	r9d, r9d
	jle	.LBB2_322
# %bb.74:
	movss	xmm0, dword ptr [rdx]           # xmm0 = mem[0],zero,zero,zero
	mov	eax, r9d
	cmp	r9d, 8
	jb	.LBB2_75
# %bb.129:
	lea	rdx, [rcx + 4*rax]
	cmp	rdx, r8
	jbe	.LBB2_180
# %bb.130:
	lea	rdx, [r8 + 4*rax]
	cmp	rdx, rcx
	jbe	.LBB2_180
.LBB2_75:
	xor	edx, edx
.LBB2_310:
	mov	rsi, rdx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB2_312
	.p2align	4, 0x90
.LBB2_311:                              # =>This Inner Loop Header: Depth=1
	movss	xmm1, dword ptr [rcx + 4*rdx]   # xmm1 = mem[0],zero,zero,zero
	addss	xmm1, xmm0
	movss	dword ptr [r8 + 4*rdx], xmm1
	add	rdx, 1
	add	rdi, -1
	jne	.LBB2_311
.LBB2_312:
	cmp	rsi, 3
	jb	.LBB2_322
	.p2align	4, 0x90
.LBB2_313:                              # =>This Inner Loop Header: Depth=1
	movss	xmm1, dword ptr [rcx + 4*rdx]   # xmm1 = mem[0],zero,zero,zero
	addss	xmm1, xmm0
	movss	dword ptr [r8 + 4*rdx], xmm1
	movss	xmm1, dword ptr [rcx + 4*rdx + 4] # xmm1 = mem[0],zero,zero,zero
	addss	xmm1, xmm0
	movss	dword ptr [r8 + 4*rdx + 4], xmm1
	movss	xmm1, dword ptr [rcx + 4*rdx + 8] # xmm1 = mem[0],zero,zero,zero
	addss	xmm1, xmm0
	movss	dword ptr [r8 + 4*rdx + 8], xmm1
	movss	xmm1, dword ptr [rcx + 4*rdx + 12] # xmm1 = mem[0],zero,zero,zero
	addss	xmm1, xmm0
	movss	dword ptr [r8 + 4*rdx + 12], xmm1
	add	rdx, 4
	cmp	rax, rdx
	jne	.LBB2_313
	jmp	.LBB2_322
.LBB2_76:
	test	r9d, r9d
	jle	.LBB2_322
# %bb.77:
	movss	xmm0, dword ptr [rdx]           # xmm0 = mem[0],zero,zero,zero
	mov	eax, r9d
	cmp	r9d, 8
	jb	.LBB2_78
# %bb.132:
	lea	rdx, [rcx + 4*rax]
	cmp	rdx, r8
	jbe	.LBB2_183
# %bb.133:
	lea	rdx, [r8 + 4*rax]
	cmp	rdx, rcx
	jbe	.LBB2_183
.LBB2_78:
	xor	edx, edx
.LBB2_318:
	mov	rsi, rdx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB2_320
	.p2align	4, 0x90
.LBB2_319:                              # =>This Inner Loop Header: Depth=1
	movaps	xmm1, xmm0
	subss	xmm1, dword ptr [rcx + 4*rdx]
	movss	dword ptr [r8 + 4*rdx], xmm1
	add	rdx, 1
	add	rdi, -1
	jne	.LBB2_319
.LBB2_320:
	cmp	rsi, 3
	jb	.LBB2_322
	.p2align	4, 0x90
.LBB2_321:                              # =>This Inner Loop Header: Depth=1
	movaps	xmm1, xmm0
	subss	xmm1, dword ptr [rcx + 4*rdx]
	movss	dword ptr [r8 + 4*rdx], xmm1
	movaps	xmm1, xmm0
	subss	xmm1, dword ptr [rcx + 4*rdx + 4]
	movss	dword ptr [r8 + 4*rdx + 4], xmm1
	movaps	xmm1, xmm0
	subss	xmm1, dword ptr [rcx + 4*rdx + 8]
	movss	dword ptr [r8 + 4*rdx + 8], xmm1
	movaps	xmm1, xmm0
	subss	xmm1, dword ptr [rcx + 4*rdx + 12]
	movss	dword ptr [r8 + 4*rdx + 12], xmm1
	add	rdx, 4
	cmp	rax, rdx
	jne	.LBB2_321
	jmp	.LBB2_322
.LBB2_106:
	and	esi, -4
	xor	edi, edi
	.p2align	4, 0x90
.LBB2_107:                              # =>This Inner Loop Header: Depth=1
	mov	rdx, qword ptr [rcx + 8*rdi]
	imul	rdx, rax
	mov	qword ptr [r8 + 8*rdi], rdx
	mov	rdx, qword ptr [rcx + 8*rdi + 8]
	imul	rdx, rax
	mov	qword ptr [r8 + 8*rdi + 8], rdx
	mov	rdx, qword ptr [rcx + 8*rdi + 16]
	imul	rdx, rax
	mov	qword ptr [r8 + 8*rdi + 16], rdx
	mov	rdx, qword ptr [rcx + 8*rdi + 24]
	imul	rdx, rax
	mov	qword ptr [r8 + 8*rdi + 24], rdx
	add	rdi, 4
	cmp	rsi, rdi
	jne	.LBB2_107
.LBB2_108:
	test	r9, r9
	je	.LBB2_322
# %bb.109:
	lea	rsi, [r8 + 8*rdi]
	lea	rcx, [rcx + 8*rdi]
	xor	edi, edi
	.p2align	4, 0x90
.LBB2_110:                              # =>This Inner Loop Header: Depth=1
	mov	rdx, qword ptr [rcx + 8*rdi]
	imul	rdx, rax
	mov	qword ptr [rsi + 8*rdi], rdx
	add	rdi, 1
	cmp	r9, rdi
	jne	.LBB2_110
.LBB2_322:
	mov	rsp, rbp
	pop	rbp
	ret
.LBB2_135:
	mov	esi, r10d
	and	esi, -8
	movd	xmm0, eax
	pshufd	xmm0, xmm0, 0                   # xmm0 = xmm0[0,0,0,0]
	lea	rdx, [rsi - 8]
	mov	r9, rdx
	shr	r9, 3
	add	r9, 1
	test	rdx, rdx
	je	.LBB2_186
# %bb.136:
	mov	rdx, r9
	and	rdx, -2
	neg	rdx
	xor	edi, edi
.LBB2_137:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rcx + 4*rdi]
	movdqu	xmm2, xmmword ptr [rcx + 4*rdi + 16]
	pmulld	xmm1, xmm0
	pmulld	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 4*rdi], xmm1
	movdqu	xmmword ptr [r8 + 4*rdi + 16], xmm2
	movdqu	xmm1, xmmword ptr [rcx + 4*rdi + 32]
	movdqu	xmm2, xmmword ptr [rcx + 4*rdi + 48]
	pmulld	xmm1, xmm0
	pmulld	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 4*rdi + 32], xmm1
	movdqu	xmmword ptr [r8 + 4*rdi + 48], xmm2
	add	rdi, 16
	add	rdx, 2
	jne	.LBB2_137
	jmp	.LBB2_187
.LBB2_138:
	mov	esi, r10d
	and	esi, -8
	movd	xmm0, eax
	pshufd	xmm0, xmm0, 0                   # xmm0 = xmm0[0,0,0,0]
	lea	rdx, [rsi - 8]
	mov	r9, rdx
	shr	r9, 3
	add	r9, 1
	test	rdx, rdx
	je	.LBB2_250
# %bb.139:
	mov	rdx, r9
	and	rdx, -2
	neg	rdx
	xor	edi, edi
.LBB2_140:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rcx + 4*rdi]
	movdqu	xmm2, xmmword ptr [rcx + 4*rdi + 16]
	paddd	xmm1, xmm0
	paddd	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 4*rdi], xmm1
	movdqu	xmmword ptr [r8 + 4*rdi + 16], xmm2
	movdqu	xmm1, xmmword ptr [rcx + 4*rdi + 32]
	movdqu	xmm2, xmmword ptr [rcx + 4*rdi + 48]
	paddd	xmm1, xmm0
	paddd	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 4*rdi + 32], xmm1
	movdqu	xmmword ptr [r8 + 4*rdi + 48], xmm2
	add	rdi, 16
	add	rdx, 2
	jne	.LBB2_140
	jmp	.LBB2_251
.LBB2_141:
	mov	esi, r10d
	and	esi, -8
	movd	xmm0, r11d
	pshufd	xmm0, xmm0, 0                   # xmm0 = xmm0[0,0,0,0]
	lea	rdx, [rsi - 8]
	mov	r9, rdx
	shr	r9, 3
	add	r9, 1
	test	rdx, rdx
	je	.LBB2_194
# %bb.142:
	mov	rdx, r9
	and	rdx, -2
	neg	rdx
	xor	edi, edi
.LBB2_143:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rcx + 4*rdi]
	movdqu	xmm2, xmmword ptr [rcx + 4*rdi + 16]
	movdqa	xmm3, xmm0
	psubd	xmm3, xmm1
	movdqa	xmm1, xmm0
	psubd	xmm1, xmm2
	movdqu	xmmword ptr [r8 + 4*rdi], xmm3
	movdqu	xmmword ptr [r8 + 4*rdi + 16], xmm1
	movdqu	xmm1, xmmword ptr [rcx + 4*rdi + 32]
	movdqu	xmm2, xmmword ptr [rcx + 4*rdi + 48]
	movdqa	xmm3, xmm0
	psubd	xmm3, xmm1
	movdqa	xmm1, xmm0
	psubd	xmm1, xmm2
	movdqu	xmmword ptr [r8 + 4*rdi + 32], xmm3
	movdqu	xmmword ptr [r8 + 4*rdi + 48], xmm1
	add	rdi, 16
	add	rdx, 2
	jne	.LBB2_143
	jmp	.LBB2_195
.LBB2_144:
	mov	edi, r10d
	and	edi, -32
	movzx	eax, dl
	movd	xmm0, eax
	pxor	xmm1, xmm1
	pshufb	xmm0, xmm1
	lea	rax, [rdi - 32]
	mov	r9, rax
	shr	r9, 5
	add	r9, 1
	pmovzxbw	xmm1, xmm0                      # xmm1 = xmm0[0],zero,xmm0[1],zero,xmm0[2],zero,xmm0[3],zero,xmm0[4],zero,xmm0[5],zero,xmm0[6],zero,xmm0[7],zero
	test	rax, rax
	je	.LBB2_258
# %bb.145:
	mov	rsi, r9
	and	rsi, -2
	neg	rsi
	xor	eax, eax
	movdqa	xmm2, xmm0
	punpckhbw	xmm2, xmm2              # xmm2 = xmm2[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	movdqa	xmm3, xmmword ptr [rip + .LCPI2_0] # xmm3 = [255,255,255,255,255,255,255,255]
	movdqa	xmm4, xmm0
	punpckhbw	xmm4, xmm4              # xmm4 = xmm4[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
.LBB2_146:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm5, xmmword ptr [rcx + rax]
	movdqu	xmm6, xmmword ptr [rcx + rax + 16]
	pmovzxbw	xmm7, xmm5                      # xmm7 = xmm5[0],zero,xmm5[1],zero,xmm5[2],zero,xmm5[3],zero,xmm5[4],zero,xmm5[5],zero,xmm5[6],zero,xmm5[7],zero
	punpckhbw	xmm5, xmm5              # xmm5 = xmm5[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	pmullw	xmm5, xmm2
	pand	xmm5, xmm3
	pmullw	xmm7, xmm1
	pand	xmm7, xmm3
	packuswb	xmm7, xmm5
	pmovzxbw	xmm5, xmm6                      # xmm5 = xmm6[0],zero,xmm6[1],zero,xmm6[2],zero,xmm6[3],zero,xmm6[4],zero,xmm6[5],zero,xmm6[6],zero,xmm6[7],zero
	punpckhbw	xmm6, xmm6              # xmm6 = xmm6[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	pmullw	xmm6, xmm4
	pand	xmm6, xmm3
	pmullw	xmm5, xmm1
	pand	xmm5, xmm3
	packuswb	xmm5, xmm6
	movdqu	xmmword ptr [r8 + rax], xmm7
	movdqu	xmmword ptr [r8 + rax + 16], xmm5
	movdqu	xmm5, xmmword ptr [rcx + rax + 32]
	movdqu	xmm6, xmmword ptr [rcx + rax + 48]
	pmovzxbw	xmm7, xmm5                      # xmm7 = xmm5[0],zero,xmm5[1],zero,xmm5[2],zero,xmm5[3],zero,xmm5[4],zero,xmm5[5],zero,xmm5[6],zero,xmm5[7],zero
	punpckhbw	xmm5, xmm5              # xmm5 = xmm5[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	pmullw	xmm5, xmm2
	pand	xmm5, xmm3
	pmullw	xmm7, xmm1
	pand	xmm7, xmm3
	packuswb	xmm7, xmm5
	pmovzxbw	xmm5, xmm6                      # xmm5 = xmm6[0],zero,xmm6[1],zero,xmm6[2],zero,xmm6[3],zero,xmm6[4],zero,xmm6[5],zero,xmm6[6],zero,xmm6[7],zero
	punpckhbw	xmm6, xmm6              # xmm6 = xmm6[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	pmullw	xmm6, xmm4
	pand	xmm6, xmm3
	pmullw	xmm5, xmm1
	pand	xmm5, xmm3
	packuswb	xmm5, xmm6
	movdqu	xmmword ptr [r8 + rax + 32], xmm7
	movdqu	xmmword ptr [r8 + rax + 48], xmm5
	add	rax, 64
	add	rsi, 2
	jne	.LBB2_146
	jmp	.LBB2_259
.LBB2_147:
	mov	esi, r10d
	and	esi, -16
	movd	xmm0, eax
	pshuflw	xmm0, xmm0, 224                 # xmm0 = xmm0[0,0,2,3,4,5,6,7]
	pshufd	xmm0, xmm0, 0                   # xmm0 = xmm0[0,0,0,0]
	lea	rdx, [rsi - 16]
	mov	r9, rdx
	shr	r9, 4
	add	r9, 1
	test	rdx, rdx
	je	.LBB2_202
# %bb.148:
	mov	rdx, r9
	and	rdx, -2
	neg	rdx
	xor	edi, edi
.LBB2_149:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rcx + 2*rdi]
	movdqu	xmm2, xmmword ptr [rcx + 2*rdi + 16]
	pmullw	xmm1, xmm0
	pmullw	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 2*rdi], xmm1
	movdqu	xmmword ptr [r8 + 2*rdi + 16], xmm2
	movdqu	xmm1, xmmword ptr [rcx + 2*rdi + 32]
	movdqu	xmm2, xmmword ptr [rcx + 2*rdi + 48]
	pmullw	xmm1, xmm0
	pmullw	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 2*rdi + 32], xmm1
	movdqu	xmmword ptr [r8 + 2*rdi + 48], xmm2
	add	rdi, 32
	add	rdx, 2
	jne	.LBB2_149
	jmp	.LBB2_203
.LBB2_150:
	mov	esi, r10d
	and	esi, -32
	movzx	edx, al
	movd	xmm0, edx
	pxor	xmm1, xmm1
	pshufb	xmm0, xmm1
	lea	rdx, [rsi - 32]
	mov	r9, rdx
	shr	r9, 5
	add	r9, 1
	test	rdx, rdx
	je	.LBB2_266
# %bb.151:
	mov	rdx, r9
	and	rdx, -2
	neg	rdx
	xor	edi, edi
.LBB2_152:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rcx + rdi]
	movdqu	xmm2, xmmword ptr [rcx + rdi + 16]
	paddb	xmm1, xmm0
	paddb	xmm2, xmm0
	movdqu	xmmword ptr [r8 + rdi], xmm1
	movdqu	xmmword ptr [r8 + rdi + 16], xmm2
	movdqu	xmm1, xmmword ptr [rcx + rdi + 32]
	movdqu	xmm2, xmmword ptr [rcx + rdi + 48]
	paddb	xmm1, xmm0
	paddb	xmm2, xmm0
	movdqu	xmmword ptr [r8 + rdi + 32], xmm1
	movdqu	xmmword ptr [r8 + rdi + 48], xmm2
	add	rdi, 64
	add	rdx, 2
	jne	.LBB2_152
	jmp	.LBB2_267
.LBB2_153:
	mov	esi, r10d
	and	esi, -16
	movd	xmm0, eax
	pshuflw	xmm0, xmm0, 224                 # xmm0 = xmm0[0,0,2,3,4,5,6,7]
	pshufd	xmm0, xmm0, 0                   # xmm0 = xmm0[0,0,0,0]
	lea	rdx, [rsi - 16]
	mov	r9, rdx
	shr	r9, 4
	add	r9, 1
	test	rdx, rdx
	je	.LBB2_210
# %bb.154:
	mov	rdx, r9
	and	rdx, -2
	neg	rdx
	xor	edi, edi
.LBB2_155:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rcx + 2*rdi]
	movdqu	xmm2, xmmword ptr [rcx + 2*rdi + 16]
	paddw	xmm1, xmm0
	paddw	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 2*rdi], xmm1
	movdqu	xmmword ptr [r8 + 2*rdi + 16], xmm2
	movdqu	xmm1, xmmword ptr [rcx + 2*rdi + 32]
	movdqu	xmm2, xmmword ptr [rcx + 2*rdi + 48]
	paddw	xmm1, xmm0
	paddw	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 2*rdi + 32], xmm1
	movdqu	xmmword ptr [r8 + 2*rdi + 48], xmm2
	add	rdi, 32
	add	rdx, 2
	jne	.LBB2_155
	jmp	.LBB2_211
.LBB2_156:
	mov	esi, r10d
	and	esi, -32
	movzx	edx, r11b
	movd	xmm0, edx
	pxor	xmm1, xmm1
	pshufb	xmm0, xmm1
	lea	rdx, [rsi - 32]
	mov	r9, rdx
	shr	r9, 5
	add	r9, 1
	test	rdx, rdx
	je	.LBB2_218
# %bb.157:
	mov	rdx, r9
	and	rdx, -2
	neg	rdx
	xor	edi, edi
.LBB2_158:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rcx + rdi]
	movdqu	xmm2, xmmword ptr [rcx + rdi + 16]
	movdqa	xmm3, xmm0
	psubb	xmm3, xmm1
	movdqa	xmm1, xmm0
	psubb	xmm1, xmm2
	movdqu	xmmword ptr [r8 + rdi], xmm3
	movdqu	xmmword ptr [r8 + rdi + 16], xmm1
	movdqu	xmm1, xmmword ptr [rcx + rdi + 32]
	movdqu	xmm2, xmmword ptr [rcx + rdi + 48]
	movdqa	xmm3, xmm0
	psubb	xmm3, xmm1
	movdqa	xmm1, xmm0
	psubb	xmm1, xmm2
	movdqu	xmmword ptr [r8 + rdi + 32], xmm3
	movdqu	xmmword ptr [r8 + rdi + 48], xmm1
	add	rdi, 64
	add	rdx, 2
	jne	.LBB2_158
	jmp	.LBB2_219
.LBB2_159:
	mov	esi, r10d
	and	esi, -16
	movd	xmm0, eax
	pshuflw	xmm0, xmm0, 224                 # xmm0 = xmm0[0,0,2,3,4,5,6,7]
	pshufd	xmm0, xmm0, 0                   # xmm0 = xmm0[0,0,0,0]
	lea	rdx, [rsi - 16]
	mov	r9, rdx
	shr	r9, 4
	add	r9, 1
	test	rdx, rdx
	je	.LBB2_226
# %bb.160:
	mov	rdx, r9
	and	rdx, -2
	neg	rdx
	xor	edi, edi
.LBB2_161:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rcx + 2*rdi]
	movdqu	xmm2, xmmword ptr [rcx + 2*rdi + 16]
	movdqa	xmm3, xmm0
	psubw	xmm3, xmm1
	movdqa	xmm1, xmm0
	psubw	xmm1, xmm2
	movdqu	xmmword ptr [r8 + 2*rdi], xmm3
	movdqu	xmmword ptr [r8 + 2*rdi + 16], xmm1
	movdqu	xmm1, xmmword ptr [rcx + 2*rdi + 32]
	movdqu	xmm2, xmmword ptr [rcx + 2*rdi + 48]
	movdqa	xmm3, xmm0
	psubw	xmm3, xmm1
	movdqa	xmm1, xmm0
	psubw	xmm1, xmm2
	movdqu	xmmword ptr [r8 + 2*rdi + 32], xmm3
	movdqu	xmmword ptr [r8 + 2*rdi + 48], xmm1
	add	rdi, 32
	add	rdx, 2
	jne	.LBB2_161
	jmp	.LBB2_227
.LBB2_162:
	mov	esi, r10d
	and	esi, -4
	movq	xmm0, rax
	pshufd	xmm0, xmm0, 68                  # xmm0 = xmm0[0,1,0,1]
	lea	rdx, [rsi - 4]
	mov	r9, rdx
	shr	r9, 2
	add	r9, 1
	test	rdx, rdx
	je	.LBB2_234
# %bb.163:
	mov	rdx, r9
	and	rdx, -2
	neg	rdx
	xor	edi, edi
.LBB2_164:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rcx + 8*rdi]
	movdqu	xmm2, xmmword ptr [rcx + 8*rdi + 16]
	paddq	xmm1, xmm0
	paddq	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 8*rdi], xmm1
	movdqu	xmmword ptr [r8 + 8*rdi + 16], xmm2
	movdqu	xmm1, xmmword ptr [rcx + 8*rdi + 32]
	movdqu	xmm2, xmmword ptr [rcx + 8*rdi + 48]
	paddq	xmm1, xmm0
	paddq	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 8*rdi + 32], xmm1
	movdqu	xmmword ptr [r8 + 8*rdi + 48], xmm2
	add	rdi, 8
	add	rdx, 2
	jne	.LBB2_164
	jmp	.LBB2_235
.LBB2_165:
	mov	esi, r10d
	and	esi, -4
	movq	xmm0, r11
	pshufd	xmm0, xmm0, 68                  # xmm0 = xmm0[0,1,0,1]
	lea	rdx, [rsi - 4]
	mov	r9, rdx
	shr	r9, 2
	add	r9, 1
	test	rdx, rdx
	je	.LBB2_242
# %bb.166:
	mov	rdx, r9
	and	rdx, -2
	neg	rdx
	xor	edi, edi
.LBB2_167:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rcx + 8*rdi]
	movdqu	xmm2, xmmword ptr [rcx + 8*rdi + 16]
	movdqa	xmm3, xmm0
	psubq	xmm3, xmm1
	movdqa	xmm1, xmm0
	psubq	xmm1, xmm2
	movdqu	xmmword ptr [r8 + 8*rdi], xmm3
	movdqu	xmmword ptr [r8 + 8*rdi + 16], xmm1
	movdqu	xmm1, xmmword ptr [rcx + 8*rdi + 32]
	movdqu	xmm2, xmmword ptr [rcx + 8*rdi + 48]
	movdqa	xmm3, xmm0
	psubq	xmm3, xmm1
	movdqa	xmm1, xmm0
	psubq	xmm1, xmm2
	movdqu	xmmword ptr [r8 + 8*rdi + 32], xmm3
	movdqu	xmmword ptr [r8 + 8*rdi + 48], xmm1
	add	rdi, 8
	add	rdx, 2
	jne	.LBB2_167
	jmp	.LBB2_243
.LBB2_168:
	mov	edx, eax
	and	edx, -4
	movddup	xmm1, xmm0                      # xmm1 = xmm0[0,0]
	lea	rsi, [rdx - 4]
	mov	r9, rsi
	shr	r9, 2
	add	r9, 1
	test	rsi, rsi
	je	.LBB2_274
# %bb.169:
	mov	rsi, r9
	and	rsi, -2
	neg	rsi
	xor	edi, edi
.LBB2_170:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm2, xmmword ptr [rcx + 8*rdi]
	movupd	xmm3, xmmword ptr [rcx + 8*rdi + 16]
	mulpd	xmm2, xmm1
	mulpd	xmm3, xmm1
	movupd	xmmword ptr [r8 + 8*rdi], xmm2
	movupd	xmmword ptr [r8 + 8*rdi + 16], xmm3
	movupd	xmm2, xmmword ptr [rcx + 8*rdi + 32]
	movupd	xmm3, xmmword ptr [rcx + 8*rdi + 48]
	mulpd	xmm2, xmm1
	mulpd	xmm3, xmm1
	movupd	xmmword ptr [r8 + 8*rdi + 32], xmm2
	movupd	xmmword ptr [r8 + 8*rdi + 48], xmm3
	add	rdi, 8
	add	rsi, 2
	jne	.LBB2_170
	jmp	.LBB2_275
.LBB2_171:
	mov	edx, eax
	and	edx, -4
	movddup	xmm1, xmm0                      # xmm1 = xmm0[0,0]
	lea	rsi, [rdx - 4]
	mov	r9, rsi
	shr	r9, 2
	add	r9, 1
	test	rsi, rsi
	je	.LBB2_282
# %bb.172:
	mov	rsi, r9
	and	rsi, -2
	neg	rsi
	xor	edi, edi
.LBB2_173:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm2, xmmword ptr [rcx + 8*rdi]
	movupd	xmm3, xmmword ptr [rcx + 8*rdi + 16]
	addpd	xmm2, xmm1
	addpd	xmm3, xmm1
	movupd	xmmword ptr [r8 + 8*rdi], xmm2
	movupd	xmmword ptr [r8 + 8*rdi + 16], xmm3
	movupd	xmm2, xmmword ptr [rcx + 8*rdi + 32]
	movupd	xmm3, xmmword ptr [rcx + 8*rdi + 48]
	addpd	xmm2, xmm1
	addpd	xmm3, xmm1
	movupd	xmmword ptr [r8 + 8*rdi + 32], xmm2
	movupd	xmmword ptr [r8 + 8*rdi + 48], xmm3
	add	rdi, 8
	add	rsi, 2
	jne	.LBB2_173
	jmp	.LBB2_283
.LBB2_174:
	mov	edx, eax
	and	edx, -4
	movddup	xmm1, xmm0                      # xmm1 = xmm0[0,0]
	lea	rsi, [rdx - 4]
	mov	r9, rsi
	shr	r9, 2
	add	r9, 1
	test	rsi, rsi
	je	.LBB2_290
# %bb.175:
	mov	rsi, r9
	and	rsi, -2
	neg	rsi
	xor	edi, edi
.LBB2_176:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm2, xmmword ptr [rcx + 8*rdi]
	movupd	xmm3, xmmword ptr [rcx + 8*rdi + 16]
	movapd	xmm4, xmm1
	subpd	xmm4, xmm2
	movapd	xmm2, xmm1
	subpd	xmm2, xmm3
	movupd	xmmword ptr [r8 + 8*rdi], xmm4
	movupd	xmmword ptr [r8 + 8*rdi + 16], xmm2
	movupd	xmm2, xmmword ptr [rcx + 8*rdi + 32]
	movupd	xmm3, xmmword ptr [rcx + 8*rdi + 48]
	movapd	xmm4, xmm1
	subpd	xmm4, xmm2
	movapd	xmm2, xmm1
	subpd	xmm2, xmm3
	movupd	xmmword ptr [r8 + 8*rdi + 32], xmm4
	movupd	xmmword ptr [r8 + 8*rdi + 48], xmm2
	add	rdi, 8
	add	rsi, 2
	jne	.LBB2_176
	jmp	.LBB2_291
.LBB2_177:
	mov	edx, eax
	and	edx, -8
	movaps	xmm1, xmm0
	shufps	xmm1, xmm0, 0                   # xmm1 = xmm1[0,0],xmm0[0,0]
	lea	rsi, [rdx - 8]
	mov	r9, rsi
	shr	r9, 3
	add	r9, 1
	test	rsi, rsi
	je	.LBB2_298
# %bb.178:
	mov	rsi, r9
	and	rsi, -2
	neg	rsi
	xor	edi, edi
.LBB2_179:                              # =>This Inner Loop Header: Depth=1
	movups	xmm2, xmmword ptr [rcx + 4*rdi]
	movups	xmm3, xmmword ptr [rcx + 4*rdi + 16]
	mulps	xmm2, xmm1
	mulps	xmm3, xmm1
	movups	xmmword ptr [r8 + 4*rdi], xmm2
	movups	xmmword ptr [r8 + 4*rdi + 16], xmm3
	movups	xmm2, xmmword ptr [rcx + 4*rdi + 32]
	movups	xmm3, xmmword ptr [rcx + 4*rdi + 48]
	mulps	xmm2, xmm1
	mulps	xmm3, xmm1
	movups	xmmword ptr [r8 + 4*rdi + 32], xmm2
	movups	xmmword ptr [r8 + 4*rdi + 48], xmm3
	add	rdi, 16
	add	rsi, 2
	jne	.LBB2_179
	jmp	.LBB2_299
.LBB2_180:
	mov	edx, eax
	and	edx, -8
	movaps	xmm1, xmm0
	shufps	xmm1, xmm0, 0                   # xmm1 = xmm1[0,0],xmm0[0,0]
	lea	rsi, [rdx - 8]
	mov	r9, rsi
	shr	r9, 3
	add	r9, 1
	test	rsi, rsi
	je	.LBB2_306
# %bb.181:
	mov	rsi, r9
	and	rsi, -2
	neg	rsi
	xor	edi, edi
.LBB2_182:                              # =>This Inner Loop Header: Depth=1
	movups	xmm2, xmmword ptr [rcx + 4*rdi]
	movups	xmm3, xmmword ptr [rcx + 4*rdi + 16]
	addps	xmm2, xmm1
	addps	xmm3, xmm1
	movups	xmmword ptr [r8 + 4*rdi], xmm2
	movups	xmmword ptr [r8 + 4*rdi + 16], xmm3
	movups	xmm2, xmmword ptr [rcx + 4*rdi + 32]
	movups	xmm3, xmmword ptr [rcx + 4*rdi + 48]
	addps	xmm2, xmm1
	addps	xmm3, xmm1
	movups	xmmword ptr [r8 + 4*rdi + 32], xmm2
	movups	xmmword ptr [r8 + 4*rdi + 48], xmm3
	add	rdi, 16
	add	rsi, 2
	jne	.LBB2_182
	jmp	.LBB2_307
.LBB2_183:
	mov	edx, eax
	and	edx, -8
	movaps	xmm1, xmm0
	shufps	xmm1, xmm0, 0                   # xmm1 = xmm1[0,0],xmm0[0,0]
	lea	rsi, [rdx - 8]
	mov	r9, rsi
	shr	r9, 3
	add	r9, 1
	test	rsi, rsi
	je	.LBB2_314
# %bb.184:
	mov	rsi, r9
	and	rsi, -2
	neg	rsi
	xor	edi, edi
.LBB2_185:                              # =>This Inner Loop Header: Depth=1
	movups	xmm2, xmmword ptr [rcx + 4*rdi]
	movups	xmm3, xmmword ptr [rcx + 4*rdi + 16]
	movaps	xmm4, xmm1
	subps	xmm4, xmm2
	movaps	xmm2, xmm1
	subps	xmm2, xmm3
	movups	xmmword ptr [r8 + 4*rdi], xmm4
	movups	xmmword ptr [r8 + 4*rdi + 16], xmm2
	movups	xmm2, xmmword ptr [rcx + 4*rdi + 32]
	movups	xmm3, xmmword ptr [rcx + 4*rdi + 48]
	movaps	xmm4, xmm1
	subps	xmm4, xmm2
	movaps	xmm2, xmm1
	subps	xmm2, xmm3
	movups	xmmword ptr [r8 + 4*rdi + 32], xmm4
	movups	xmmword ptr [r8 + 4*rdi + 48], xmm2
	add	rdi, 16
	add	rsi, 2
	jne	.LBB2_185
	jmp	.LBB2_315
.LBB2_186:
	xor	edi, edi
.LBB2_187:
	test	r9b, 1
	je	.LBB2_189
# %bb.188:
	movdqu	xmm1, xmmword ptr [rcx + 4*rdi]
	movdqu	xmm2, xmmword ptr [rcx + 4*rdi + 16]
	pmulld	xmm1, xmm0
	pmulld	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 4*rdi], xmm1
	movdqu	xmmword ptr [r8 + 4*rdi + 16], xmm2
.LBB2_189:
	cmp	rsi, r10
	je	.LBB2_322
	jmp	.LBB2_190
.LBB2_194:
	xor	edi, edi
.LBB2_195:
	test	r9b, 1
	je	.LBB2_197
# %bb.196:
	movdqu	xmm1, xmmword ptr [rcx + 4*rdi]
	movdqu	xmm2, xmmword ptr [rcx + 4*rdi + 16]
	movdqa	xmm3, xmm0
	psubd	xmm3, xmm1
	psubd	xmm0, xmm2
	movdqu	xmmword ptr [r8 + 4*rdi], xmm3
	movdqu	xmmword ptr [r8 + 4*rdi + 16], xmm0
.LBB2_197:
	cmp	rsi, r10
	je	.LBB2_322
	jmp	.LBB2_198
.LBB2_202:
	xor	edi, edi
.LBB2_203:
	test	r9b, 1
	je	.LBB2_205
# %bb.204:
	movdqu	xmm1, xmmword ptr [rcx + 2*rdi]
	movdqu	xmm2, xmmword ptr [rcx + 2*rdi + 16]
	pmullw	xmm1, xmm0
	pmullw	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 2*rdi], xmm1
	movdqu	xmmword ptr [r8 + 2*rdi + 16], xmm2
.LBB2_205:
	cmp	rsi, r10
	je	.LBB2_322
	jmp	.LBB2_206
.LBB2_210:
	xor	edi, edi
.LBB2_211:
	test	r9b, 1
	je	.LBB2_213
# %bb.212:
	movdqu	xmm1, xmmword ptr [rcx + 2*rdi]
	movdqu	xmm2, xmmword ptr [rcx + 2*rdi + 16]
	paddw	xmm1, xmm0
	paddw	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 2*rdi], xmm1
	movdqu	xmmword ptr [r8 + 2*rdi + 16], xmm2
.LBB2_213:
	cmp	rsi, r10
	je	.LBB2_322
	jmp	.LBB2_214
.LBB2_218:
	xor	edi, edi
.LBB2_219:
	test	r9b, 1
	je	.LBB2_221
# %bb.220:
	movdqu	xmm1, xmmword ptr [rcx + rdi]
	movdqu	xmm2, xmmword ptr [rcx + rdi + 16]
	movdqa	xmm3, xmm0
	psubb	xmm3, xmm1
	psubb	xmm0, xmm2
	movdqu	xmmword ptr [r8 + rdi], xmm3
	movdqu	xmmword ptr [r8 + rdi + 16], xmm0
.LBB2_221:
	cmp	rsi, r10
	je	.LBB2_322
	jmp	.LBB2_222
.LBB2_226:
	xor	edi, edi
.LBB2_227:
	test	r9b, 1
	je	.LBB2_229
# %bb.228:
	movdqu	xmm1, xmmword ptr [rcx + 2*rdi]
	movdqu	xmm2, xmmword ptr [rcx + 2*rdi + 16]
	movdqa	xmm3, xmm0
	psubw	xmm3, xmm1
	psubw	xmm0, xmm2
	movdqu	xmmword ptr [r8 + 2*rdi], xmm3
	movdqu	xmmword ptr [r8 + 2*rdi + 16], xmm0
.LBB2_229:
	cmp	rsi, r10
	je	.LBB2_322
	jmp	.LBB2_230
.LBB2_234:
	xor	edi, edi
.LBB2_235:
	test	r9b, 1
	je	.LBB2_237
# %bb.236:
	movdqu	xmm1, xmmword ptr [rcx + 8*rdi]
	movdqu	xmm2, xmmword ptr [rcx + 8*rdi + 16]
	paddq	xmm1, xmm0
	paddq	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 8*rdi], xmm1
	movdqu	xmmword ptr [r8 + 8*rdi + 16], xmm2
.LBB2_237:
	cmp	rsi, r10
	je	.LBB2_322
	jmp	.LBB2_238
.LBB2_242:
	xor	edi, edi
.LBB2_243:
	test	r9b, 1
	je	.LBB2_245
# %bb.244:
	movdqu	xmm1, xmmword ptr [rcx + 8*rdi]
	movdqu	xmm2, xmmword ptr [rcx + 8*rdi + 16]
	movdqa	xmm3, xmm0
	psubq	xmm3, xmm1
	psubq	xmm0, xmm2
	movdqu	xmmword ptr [r8 + 8*rdi], xmm3
	movdqu	xmmword ptr [r8 + 8*rdi + 16], xmm0
.LBB2_245:
	cmp	rsi, r10
	je	.LBB2_322
	jmp	.LBB2_246
.LBB2_250:
	xor	edi, edi
.LBB2_251:
	test	r9b, 1
	je	.LBB2_253
# %bb.252:
	movdqu	xmm1, xmmword ptr [rcx + 4*rdi]
	movdqu	xmm2, xmmword ptr [rcx + 4*rdi + 16]
	paddd	xmm1, xmm0
	paddd	xmm2, xmm0
	movdqu	xmmword ptr [r8 + 4*rdi], xmm1
	movdqu	xmmword ptr [r8 + 4*rdi + 16], xmm2
.LBB2_253:
	cmp	rsi, r10
	je	.LBB2_322
	jmp	.LBB2_254
.LBB2_258:
	xor	eax, eax
.LBB2_259:
	test	r9b, 1
	je	.LBB2_261
# %bb.260:
	movdqu	xmm2, xmmword ptr [rcx + rax]
	movdqu	xmm3, xmmword ptr [rcx + rax + 16]
	movdqa	xmm4, xmm0
	punpckhbw	xmm4, xmm4              # xmm4 = xmm4[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	pmovzxbw	xmm5, xmm2                      # xmm5 = xmm2[0],zero,xmm2[1],zero,xmm2[2],zero,xmm2[3],zero,xmm2[4],zero,xmm2[5],zero,xmm2[6],zero,xmm2[7],zero
	punpckhbw	xmm2, xmm2              # xmm2 = xmm2[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	pmullw	xmm2, xmm4
	movdqa	xmm4, xmmword ptr [rip + .LCPI2_0] # xmm4 = [255,255,255,255,255,255,255,255]
	pand	xmm2, xmm4
	pmullw	xmm5, xmm1
	pand	xmm5, xmm4
	packuswb	xmm5, xmm2
	punpckhbw	xmm0, xmm0              # xmm0 = xmm0[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	pmovzxbw	xmm2, xmm3                      # xmm2 = xmm3[0],zero,xmm3[1],zero,xmm3[2],zero,xmm3[3],zero,xmm3[4],zero,xmm3[5],zero,xmm3[6],zero,xmm3[7],zero
	punpckhbw	xmm3, xmm3              # xmm3 = xmm3[8,8,9,9,10,10,11,11,12,12,13,13,14,14,15,15]
	pmullw	xmm3, xmm0
	pand	xmm3, xmm4
	pmullw	xmm2, xmm1
	pand	xmm2, xmm4
	packuswb	xmm2, xmm3
	movdqu	xmmword ptr [r8 + rax], xmm5
	movdqu	xmmword ptr [r8 + rax + 16], xmm2
.LBB2_261:
	cmp	rdi, r10
	je	.LBB2_322
	jmp	.LBB2_262
.LBB2_266:
	xor	edi, edi
.LBB2_267:
	test	r9b, 1
	je	.LBB2_269
# %bb.268:
	movdqu	xmm1, xmmword ptr [rcx + rdi]
	movdqu	xmm2, xmmword ptr [rcx + rdi + 16]
	paddb	xmm1, xmm0
	paddb	xmm2, xmm0
	movdqu	xmmword ptr [r8 + rdi], xmm1
	movdqu	xmmword ptr [r8 + rdi + 16], xmm2
.LBB2_269:
	cmp	rsi, r10
	je	.LBB2_322
	jmp	.LBB2_270
.LBB2_274:
	xor	edi, edi
.LBB2_275:
	test	r9b, 1
	je	.LBB2_277
# %bb.276:
	movupd	xmm2, xmmword ptr [rcx + 8*rdi]
	movupd	xmm3, xmmword ptr [rcx + 8*rdi + 16]
	mulpd	xmm2, xmm1
	mulpd	xmm3, xmm1
	movupd	xmmword ptr [r8 + 8*rdi], xmm2
	movupd	xmmword ptr [r8 + 8*rdi + 16], xmm3
.LBB2_277:
	cmp	rdx, rax
	je	.LBB2_322
	jmp	.LBB2_278
.LBB2_282:
	xor	edi, edi
.LBB2_283:
	test	r9b, 1
	je	.LBB2_285
# %bb.284:
	movupd	xmm2, xmmword ptr [rcx + 8*rdi]
	movupd	xmm3, xmmword ptr [rcx + 8*rdi + 16]
	addpd	xmm2, xmm1
	addpd	xmm3, xmm1
	movupd	xmmword ptr [r8 + 8*rdi], xmm2
	movupd	xmmword ptr [r8 + 8*rdi + 16], xmm3
.LBB2_285:
	cmp	rdx, rax
	je	.LBB2_322
	jmp	.LBB2_286
.LBB2_290:
	xor	edi, edi
.LBB2_291:
	test	r9b, 1
	je	.LBB2_293
# %bb.292:
	movupd	xmm2, xmmword ptr [rcx + 8*rdi]
	movupd	xmm3, xmmword ptr [rcx + 8*rdi + 16]
	movapd	xmm4, xmm1
	subpd	xmm4, xmm2
	subpd	xmm1, xmm3
	movupd	xmmword ptr [r8 + 8*rdi], xmm4
	movupd	xmmword ptr [r8 + 8*rdi + 16], xmm1
.LBB2_293:
	cmp	rdx, rax
	je	.LBB2_322
	jmp	.LBB2_294
.LBB2_298:
	xor	edi, edi
.LBB2_299:
	test	r9b, 1
	je	.LBB2_301
# %bb.300:
	movups	xmm2, xmmword ptr [rcx + 4*rdi]
	movups	xmm3, xmmword ptr [rcx + 4*rdi + 16]
	mulps	xmm2, xmm1
	mulps	xmm3, xmm1
	movups	xmmword ptr [r8 + 4*rdi], xmm2
	movups	xmmword ptr [r8 + 4*rdi + 16], xmm3
.LBB2_301:
	cmp	rdx, rax
	je	.LBB2_322
	jmp	.LBB2_302
.LBB2_306:
	xor	edi, edi
.LBB2_307:
	test	r9b, 1
	je	.LBB2_309
# %bb.308:
	movups	xmm2, xmmword ptr [rcx + 4*rdi]
	movups	xmm3, xmmword ptr [rcx + 4*rdi + 16]
	addps	xmm2, xmm1
	addps	xmm3, xmm1
	movups	xmmword ptr [r8 + 4*rdi], xmm2
	movups	xmmword ptr [r8 + 4*rdi + 16], xmm3
.LBB2_309:
	cmp	rdx, rax
	je	.LBB2_322
	jmp	.LBB2_310
.LBB2_314:
	xor	edi, edi
.LBB2_315:
	test	r9b, 1
	je	.LBB2_317
# %bb.316:
	movups	xmm2, xmmword ptr [rcx + 4*rdi]
	movups	xmm3, xmmword ptr [rcx + 4*rdi + 16]
	movaps	xmm4, xmm1
	subps	xmm4, xmm2
	subps	xmm1, xmm3
	movups	xmmword ptr [r8 + 4*rdi], xmm4
	movups	xmmword ptr [r8 + 4*rdi + 16], xmm1
.LBB2_317:
	cmp	rdx, rax
	je	.LBB2_322
	jmp	.LBB2_318
.Lfunc_end2:
	.size	arithmetic_scalar_arr_sse4, .Lfunc_end2-arithmetic_scalar_arr_sse4
                                        # -- End function
	.section	.rodata.cst16,"aM",@progbits,16
	.p2align	4                               # -- Begin function arithmetic_unary_same_types_sse4
.LCPI3_0:
	.quad	0x8000000000000000              # double -0
	.quad	0x8000000000000000              # double -0
.LCPI3_1:
	.quad	0x3ff0000000000000              # double 1
	.quad	0x3ff0000000000000              # double 1
.LCPI3_3:
	.long	1                               # 0x1
	.long	1                               # 0x1
	.long	1                               # 0x1
	.long	1                               # 0x1
.LCPI3_4:
	.quad	1                               # 0x1
	.quad	1                               # 0x1
.LCPI3_5:
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
.LCPI3_6:
	.zero	16,1
.LCPI3_7:
	.long	0x80000000                      # float -0
	.long	0x80000000                      # float -0
	.long	0x80000000                      # float -0
	.long	0x80000000                      # float -0
.LCPI3_8:
	.quad	9223372036854775807             # 0x7fffffffffffffff
	.quad	9223372036854775807             # 0x7fffffffffffffff
.LCPI3_9:
	.long	2147483647                      # 0x7fffffff
	.long	2147483647                      # 0x7fffffff
	.long	2147483647                      # 0x7fffffff
	.long	2147483647                      # 0x7fffffff
.LCPI3_10:
	.byte	255                             # 0xff
	.byte	0                               # 0x0
	.byte	0                               # 0x0
	.byte	0                               # 0x0
	.byte	255                             # 0xff
	.byte	0                               # 0x0
	.byte	0                               # 0x0
	.byte	0                               # 0x0
	.byte	255                             # 0xff
	.byte	0                               # 0x0
	.byte	0                               # 0x0
	.byte	0                               # 0x0
	.byte	255                             # 0xff
	.byte	0                               # 0x0
	.byte	0                               # 0x0
	.byte	0                               # 0x0
	.section	.rodata.cst8,"aM",@progbits,8
	.p2align	3
.LCPI3_2:
	.quad	0x3ff0000000000000              # double 1
	.text
	.globl	arithmetic_unary_same_types_sse4
	.p2align	4, 0x90
	.type	arithmetic_unary_same_types_sse4,@function
arithmetic_unary_same_types_sse4:       # @arithmetic_unary_same_types_sse4
# %bb.0:
	push	rbp
	mov	rbp, rsp
	and	rsp, -8
                                        # kill: def $edi killed $edi def $rdi
	cmp	sil, 19
	jle	.LBB3_4
# %bb.1:
	cmp	sil, 20
	je	.LBB3_21
# %bb.2:
	cmp	sil, 26
	je	.LBB3_29
# %bb.3:
	cmp	sil, 25
	je	.LBB3_13
	jmp	.LBB3_662
.LBB3_4:
	cmp	sil, 4
	je	.LBB3_13
# %bb.5:
	cmp	sil, 5
	jne	.LBB3_662
# %bb.6:
	cmp	edi, 7
	jg	.LBB3_58
# %bb.7:
	lea	eax, [rdi - 2]
	cmp	eax, 2
	jb	.LBB3_94
# %bb.8:
	lea	eax, [rdi - 4]
	cmp	eax, 2
	jb	.LBB3_97
# %bb.9:
	add	edi, -6
	cmp	edi, 2
	jae	.LBB3_662
# %bb.10:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.11:
	mov	r9d, r8d
	cmp	r8d, 8
	jb	.LBB3_12
# %bb.160:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB3_264
# %bb.161:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB3_264
.LBB3_12:
	xor	esi, esi
.LBB3_510:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_512
	.p2align	4, 0x90
.LBB3_511:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	sub	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_511
.LBB3_512:
	cmp	r8, 3
	jb	.LBB3_662
	.p2align	4, 0x90
.LBB3_513:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	sub	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	xor	eax, eax
	sub	eax, dword ptr [rdx + 4*rsi + 4]
	mov	dword ptr [rcx + 4*rsi + 4], eax
	xor	eax, eax
	sub	eax, dword ptr [rdx + 4*rsi + 8]
	mov	dword ptr [rcx + 4*rsi + 8], eax
	xor	eax, eax
	sub	eax, dword ptr [rdx + 4*rsi + 12]
	mov	dword ptr [rcx + 4*rsi + 12], eax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_513
	jmp	.LBB3_662
.LBB3_13:
	cmp	edi, 6
	jg	.LBB3_37
# %bb.14:
	cmp	edi, 3
	jle	.LBB3_64
# %bb.15:
	cmp	edi, 4
	je	.LBB3_100
# %bb.16:
	cmp	edi, 5
	je	.LBB3_103
# %bb.17:
	cmp	edi, 6
	jne	.LBB3_662
# %bb.18:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.19:
	mov	r9d, r8d
	cmp	r8d, 8
	jb	.LBB3_20
# %bb.163:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB3_267
# %bb.164:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB3_267
.LBB3_20:
	xor	esi, esi
.LBB3_406:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_408
	.p2align	4, 0x90
.LBB3_407:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_407
.LBB3_408:
	cmp	r8, 3
	jb	.LBB3_662
	.p2align	4, 0x90
.LBB3_409:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	mov	eax, dword ptr [rdx + 4*rsi + 4]
	mov	dword ptr [rcx + 4*rsi + 4], eax
	mov	eax, dword ptr [rdx + 4*rsi + 8]
	mov	dword ptr [rcx + 4*rsi + 8], eax
	mov	eax, dword ptr [rdx + 4*rsi + 12]
	mov	dword ptr [rcx + 4*rsi + 12], eax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_409
	jmp	.LBB3_662
.LBB3_21:
	cmp	edi, 6
	jg	.LBB3_44
# %bb.22:
	cmp	edi, 3
	jle	.LBB3_74
# %bb.23:
	cmp	edi, 4
	je	.LBB3_121
# %bb.24:
	cmp	edi, 5
	je	.LBB3_124
# %bb.25:
	cmp	edi, 6
	jne	.LBB3_662
# %bb.26:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.27:
	mov	r9d, r8d
	cmp	r8d, 8
	jb	.LBB3_28
# %bb.202:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB3_302
# %bb.203:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB3_302
.LBB3_28:
	xor	esi, esi
.LBB3_526:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_528
.LBB3_527:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	cmp	dword ptr [rdx + 4*rsi], 0
	setne	al
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_527
.LBB3_528:
	cmp	r8, 3
	jb	.LBB3_662
.LBB3_529:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	cmp	dword ptr [rdx + 4*rsi], 0
	setne	al
	mov	dword ptr [rcx + 4*rsi], eax
	xor	eax, eax
	cmp	dword ptr [rdx + 4*rsi + 4], 0
	setne	al
	mov	dword ptr [rcx + 4*rsi + 4], eax
	xor	eax, eax
	cmp	dword ptr [rdx + 4*rsi + 8], 0
	setne	al
	mov	dword ptr [rcx + 4*rsi + 8], eax
	xor	eax, eax
	cmp	dword ptr [rdx + 4*rsi + 12], 0
	setne	al
	mov	dword ptr [rcx + 4*rsi + 12], eax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_529
	jmp	.LBB3_662
.LBB3_29:
	cmp	edi, 6
	jg	.LBB3_51
# %bb.30:
	cmp	edi, 3
	jle	.LBB3_79
# %bb.31:
	cmp	edi, 4
	je	.LBB3_127
# %bb.32:
	cmp	edi, 5
	je	.LBB3_130
# %bb.33:
	cmp	edi, 6
	jne	.LBB3_662
# %bb.34:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.35:
	mov	r9d, r8d
	cmp	r8d, 8
	jae	.LBB3_205
# %bb.36:
	xor	edx, edx
	jmp	.LBB3_311
.LBB3_37:
	cmp	edi, 8
	jle	.LBB3_69
# %bb.38:
	cmp	edi, 9
	je	.LBB3_106
# %bb.39:
	cmp	edi, 11
	je	.LBB3_109
# %bb.40:
	cmp	edi, 12
	jne	.LBB3_662
# %bb.41:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.42:
	mov	r9d, r8d
	cmp	r8d, 4
	jb	.LBB3_43
# %bb.166:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB3_269
# %bb.167:
	lea	rax, [rcx + 8*r9]
	cmp	rax, rdx
	jbe	.LBB3_269
.LBB3_43:
	xor	esi, esi
.LBB3_444:
	movabs	r10, 9223372036854775807
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rax, r9
	and	rax, 3
	je	.LBB3_446
	.p2align	4, 0x90
.LBB3_445:                              # =>This Inner Loop Header: Depth=1
	mov	rdi, qword ptr [rdx + 8*rsi]
	and	rdi, r10
	mov	qword ptr [rcx + 8*rsi], rdi
	add	rsi, 1
	add	rax, -1
	jne	.LBB3_445
.LBB3_446:
	cmp	r8, 3
	jb	.LBB3_662
	.p2align	4, 0x90
.LBB3_447:                              # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rdx + 8*rsi]
	and	rax, r10
	mov	qword ptr [rcx + 8*rsi], rax
	mov	rax, qword ptr [rdx + 8*rsi + 8]
	and	rax, r10
	mov	qword ptr [rcx + 8*rsi + 8], rax
	mov	rax, qword ptr [rdx + 8*rsi + 16]
	and	rax, r10
	mov	qword ptr [rcx + 8*rsi + 16], rax
	mov	rax, qword ptr [rdx + 8*rsi + 24]
	and	rax, r10
	mov	qword ptr [rcx + 8*rsi + 24], rax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_447
	jmp	.LBB3_662
.LBB3_44:
	cmp	edi, 8
	jle	.LBB3_84
# %bb.45:
	cmp	edi, 9
	je	.LBB3_133
# %bb.46:
	cmp	edi, 11
	je	.LBB3_136
# %bb.47:
	cmp	edi, 12
	jne	.LBB3_662
# %bb.48:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.49:
	mov	eax, r8d
	cmp	r8d, 4
	jb	.LBB3_50
# %bb.207:
	lea	rsi, [rdx + 8*rax]
	cmp	rsi, rcx
	jbe	.LBB3_312
# %bb.208:
	lea	rsi, [rcx + 8*rax]
	cmp	rsi, rdx
	jbe	.LBB3_312
.LBB3_50:
	xor	esi, esi
.LBB3_315:
	mov	rdi, rsi
	not	rdi
	test	al, 1
	je	.LBB3_317
# %bb.316:
	movsd	xmm0, qword ptr [rdx + 8*rsi]   # xmm0 = mem[0],zero
	movapd	xmm1, xmmword ptr [rip + .LCPI3_0] # xmm1 = [-0.0E+0,-0.0E+0]
	andpd	xmm1, xmm0
	movsd	xmm2, qword ptr [rip + .LCPI3_2] # xmm2 = mem[0],zero
	orpd	xmm2, xmm1
	xorpd	xmm1, xmm1
	cmpeqsd	xmm1, xmm0
	andnpd	xmm1, xmm2
	movapd	xmm2, xmm0
	cmpunordsd	xmm2, xmm0
	andpd	xmm0, xmm2
	andnpd	xmm2, xmm1
	orpd	xmm2, xmm0
	movlpd	qword ptr [rcx + 8*rsi], xmm2
	or	rsi, 1
.LBB3_317:
	add	rdi, rax
	je	.LBB3_662
# %bb.318:
	movapd	xmm0, xmmword ptr [rip + .LCPI3_0] # xmm0 = [-0.0E+0,-0.0E+0]
	movsd	xmm1, qword ptr [rip + .LCPI3_2] # xmm1 = mem[0],zero
	xorpd	xmm2, xmm2
.LBB3_319:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm3, qword ptr [rdx + 8*rsi]   # xmm3 = mem[0],zero
	movapd	xmm4, xmm3
	andpd	xmm4, xmm0
	orpd	xmm4, xmm1
	movapd	xmm5, xmm3
	cmpeqsd	xmm5, xmm2
	andnpd	xmm5, xmm4
	movapd	xmm4, xmm3
	cmpunordsd	xmm4, xmm3
	andpd	xmm3, xmm4
	andnpd	xmm4, xmm5
	orpd	xmm4, xmm3
	movlpd	qword ptr [rcx + 8*rsi], xmm4
	movsd	xmm3, qword ptr [rdx + 8*rsi + 8] # xmm3 = mem[0],zero
	movapd	xmm4, xmm3
	andpd	xmm4, xmm0
	orpd	xmm4, xmm1
	movapd	xmm5, xmm3
	cmpeqsd	xmm5, xmm2
	andnpd	xmm5, xmm4
	movapd	xmm4, xmm3
	cmpunordsd	xmm4, xmm3
	andpd	xmm3, xmm4
	andnpd	xmm4, xmm5
	orpd	xmm4, xmm3
	movlpd	qword ptr [rcx + 8*rsi + 8], xmm4
	add	rsi, 2
	cmp	rax, rsi
	jne	.LBB3_319
	jmp	.LBB3_662
.LBB3_51:
	cmp	edi, 8
	jle	.LBB3_89
# %bb.52:
	cmp	edi, 9
	je	.LBB3_139
# %bb.53:
	cmp	edi, 11
	je	.LBB3_142
# %bb.54:
	cmp	edi, 12
	jne	.LBB3_662
# %bb.55:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.56:
	mov	r9d, r8d
	cmp	r8d, 4
	jb	.LBB3_57
# %bb.210:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB3_320
# %bb.211:
	lea	rax, [rcx + 8*r9]
	cmp	rax, rdx
	jbe	.LBB3_320
.LBB3_57:
	xor	esi, esi
.LBB3_534:
	mov	rax, rsi
	not	rax
	add	rax, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_537
# %bb.535:
	movapd	xmm0, xmmword ptr [rip + .LCPI3_0] # xmm0 = [-0.0E+0,-0.0E+0]
.LBB3_536:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm1, qword ptr [rdx + 8*rsi]   # xmm1 = mem[0],zero
	xorpd	xmm1, xmm0
	movlpd	qword ptr [rcx + 8*rsi], xmm1
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_536
.LBB3_537:
	cmp	rax, 3
	jb	.LBB3_662
# %bb.538:
	movapd	xmm0, xmmword ptr [rip + .LCPI3_0] # xmm0 = [-0.0E+0,-0.0E+0]
.LBB3_539:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm1, qword ptr [rdx + 8*rsi]   # xmm1 = mem[0],zero
	xorpd	xmm1, xmm0
	movlpd	qword ptr [rcx + 8*rsi], xmm1
	movsd	xmm1, qword ptr [rdx + 8*rsi + 8] # xmm1 = mem[0],zero
	xorpd	xmm1, xmm0
	movlpd	qword ptr [rcx + 8*rsi + 8], xmm1
	movsd	xmm1, qword ptr [rdx + 8*rsi + 16] # xmm1 = mem[0],zero
	xorpd	xmm1, xmm0
	movlpd	qword ptr [rcx + 8*rsi + 16], xmm1
	movsd	xmm1, qword ptr [rdx + 8*rsi + 24] # xmm1 = mem[0],zero
	xorpd	xmm1, xmm0
	movlpd	qword ptr [rcx + 8*rsi + 24], xmm1
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_539
	jmp	.LBB3_662
.LBB3_58:
	lea	eax, [rdi - 8]
	cmp	eax, 2
	jb	.LBB3_112
# %bb.59:
	cmp	edi, 11
	je	.LBB3_145
# %bb.60:
	cmp	edi, 12
	jne	.LBB3_662
# %bb.61:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.62:
	mov	r9d, r8d
	cmp	r8d, 4
	jb	.LBB3_63
# %bb.213:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB3_323
# %bb.214:
	lea	rax, [rcx + 8*r9]
	cmp	rax, rdx
	jbe	.LBB3_323
.LBB3_63:
	xor	esi, esi
.LBB3_544:
	mov	rax, rsi
	not	rax
	add	rax, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_547
# %bb.545:
	movapd	xmm0, xmmword ptr [rip + .LCPI3_0] # xmm0 = [-0.0E+0,-0.0E+0]
.LBB3_546:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm1, qword ptr [rdx + 8*rsi]   # xmm1 = mem[0],zero
	xorpd	xmm1, xmm0
	movlpd	qword ptr [rcx + 8*rsi], xmm1
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_546
.LBB3_547:
	cmp	rax, 3
	jb	.LBB3_662
# %bb.548:
	movapd	xmm0, xmmword ptr [rip + .LCPI3_0] # xmm0 = [-0.0E+0,-0.0E+0]
.LBB3_549:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm1, qword ptr [rdx + 8*rsi]   # xmm1 = mem[0],zero
	xorpd	xmm1, xmm0
	movlpd	qword ptr [rcx + 8*rsi], xmm1
	movsd	xmm1, qword ptr [rdx + 8*rsi + 8] # xmm1 = mem[0],zero
	xorpd	xmm1, xmm0
	movlpd	qword ptr [rcx + 8*rsi + 8], xmm1
	movsd	xmm1, qword ptr [rdx + 8*rsi + 16] # xmm1 = mem[0],zero
	xorpd	xmm1, xmm0
	movlpd	qword ptr [rcx + 8*rsi + 16], xmm1
	movsd	xmm1, qword ptr [rdx + 8*rsi + 24] # xmm1 = mem[0],zero
	xorpd	xmm1, xmm0
	movlpd	qword ptr [rcx + 8*rsi + 24], xmm1
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_549
	jmp	.LBB3_662
.LBB3_64:
	cmp	edi, 2
	je	.LBB3_115
# %bb.65:
	cmp	edi, 3
	jne	.LBB3_662
# %bb.66:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.67:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB3_68
# %bb.169:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB3_272
# %bb.170:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB3_272
.LBB3_68:
	xor	esi, esi
.LBB3_452:
	mov	rax, rsi
	not	rax
	test	r9b, 1
	je	.LBB3_454
# %bb.453:
	movsx	edi, byte ptr [rdx + rsi]
	mov	r8d, edi
	sar	r8d, 7
	add	edi, r8d
	xor	edi, r8d
	mov	byte ptr [rcx + rsi], dil
	or	rsi, 1
.LBB3_454:
	add	rax, r9
	je	.LBB3_662
	.p2align	4, 0x90
.LBB3_455:                              # =>This Inner Loop Header: Depth=1
	movsx	eax, byte ptr [rdx + rsi]
	mov	edi, eax
	sar	edi, 7
	add	eax, edi
	xor	eax, edi
	mov	byte ptr [rcx + rsi], al
	movsx	eax, byte ptr [rdx + rsi + 1]
	mov	edi, eax
	sar	edi, 7
	add	eax, edi
	xor	eax, edi
	mov	byte ptr [rcx + rsi + 1], al
	add	rsi, 2
	cmp	r9, rsi
	jne	.LBB3_455
	jmp	.LBB3_662
.LBB3_69:
	cmp	edi, 7
	je	.LBB3_118
# %bb.70:
	cmp	edi, 8
	jne	.LBB3_662
# %bb.71:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.72:
	mov	r9d, r8d
	cmp	r8d, 4
	jb	.LBB3_73
# %bb.172:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB3_275
# %bb.173:
	lea	rax, [rcx + 8*r9]
	cmp	rax, rdx
	jbe	.LBB3_275
.LBB3_73:
	xor	esi, esi
.LBB3_416:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_418
	.p2align	4, 0x90
.LBB3_417:                              # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rdx + 8*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_417
.LBB3_418:
	cmp	r8, 3
	jb	.LBB3_662
	.p2align	4, 0x90
.LBB3_419:                              # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rdx + 8*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	mov	rax, qword ptr [rdx + 8*rsi + 8]
	mov	qword ptr [rcx + 8*rsi + 8], rax
	mov	rax, qword ptr [rdx + 8*rsi + 16]
	mov	qword ptr [rcx + 8*rsi + 16], rax
	mov	rax, qword ptr [rdx + 8*rsi + 24]
	mov	qword ptr [rcx + 8*rsi + 24], rax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_419
	jmp	.LBB3_662
.LBB3_74:
	cmp	edi, 2
	je	.LBB3_148
# %bb.75:
	cmp	edi, 3
	jne	.LBB3_662
# %bb.76:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.77:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB3_78
# %bb.216:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB3_326
# %bb.217:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB3_326
.LBB3_78:
	xor	esi, esi
.LBB3_554:
	mov	rax, rsi
	not	rax
	test	r9b, 1
	je	.LBB3_556
# %bb.555:
	mov	dil, byte ptr [rdx + rsi]
	test	dil, dil
	setne	r8b
	neg	r8b
	test	dil, dil
	movzx	r8d, r8b
	mov	edi, 1
	cmovle	edi, r8d
	mov	byte ptr [rcx + rsi], dil
	or	rsi, 1
.LBB3_556:
	add	rax, r9
	je	.LBB3_662
# %bb.557:
	mov	edi, 1
.LBB3_558:                              # =>This Inner Loop Header: Depth=1
	movzx	r8d, byte ptr [rdx + rsi]
	test	r8b, r8b
	setne	al
	neg	al
	test	r8b, r8b
	movzx	eax, al
	cmovg	eax, edi
	mov	byte ptr [rcx + rsi], al
	movzx	r8d, byte ptr [rdx + rsi + 1]
	test	r8b, r8b
	setne	al
	neg	al
	test	r8b, r8b
	movzx	eax, al
	cmovg	eax, edi
	mov	byte ptr [rcx + rsi + 1], al
	add	rsi, 2
	cmp	r9, rsi
	jne	.LBB3_558
	jmp	.LBB3_662
.LBB3_79:
	cmp	edi, 2
	je	.LBB3_151
# %bb.80:
	cmp	edi, 3
	jne	.LBB3_662
# %bb.81:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.82:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB3_83
# %bb.219:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB3_329
# %bb.220:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB3_329
.LBB3_83:
	xor	esi, esi
.LBB3_563:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_565
.LBB3_564:                              # =>This Inner Loop Header: Depth=1
	movzx	r10d, byte ptr [rdx + rsi]
	xor	eax, eax
	sub	al, r10b
	mov	byte ptr [rcx + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_564
.LBB3_565:
	cmp	r8, 3
	jb	.LBB3_662
.LBB3_566:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	sub	al, byte ptr [rdx + rsi]
	mov	byte ptr [rcx + rsi], al
	xor	eax, eax
	sub	al, byte ptr [rdx + rsi + 1]
	mov	byte ptr [rcx + rsi + 1], al
	xor	eax, eax
	sub	al, byte ptr [rdx + rsi + 2]
	mov	byte ptr [rcx + rsi + 2], al
	movzx	eax, byte ptr [rdx + rsi + 3]
	xor	edi, edi
	sub	dil, al
	mov	byte ptr [rcx + rsi + 3], dil
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_566
	jmp	.LBB3_662
.LBB3_84:
	cmp	edi, 7
	je	.LBB3_154
# %bb.85:
	cmp	edi, 8
	jne	.LBB3_662
# %bb.86:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.87:
	mov	r9d, r8d
	cmp	r8d, 4
	jb	.LBB3_88
# %bb.222:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB3_332
# %bb.223:
	lea	rax, [rcx + 8*r9]
	cmp	rax, rdx
	jbe	.LBB3_332
.LBB3_88:
	xor	esi, esi
.LBB3_571:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_573
.LBB3_572:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	cmp	qword ptr [rdx + 8*rsi], 0
	setne	al
	mov	qword ptr [rcx + 8*rsi], rax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_572
.LBB3_573:
	cmp	r8, 3
	jb	.LBB3_662
.LBB3_574:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	cmp	qword ptr [rdx + 8*rsi], 0
	setne	al
	mov	qword ptr [rcx + 8*rsi], rax
	xor	eax, eax
	cmp	qword ptr [rdx + 8*rsi + 8], 0
	setne	al
	mov	qword ptr [rcx + 8*rsi + 8], rax
	xor	eax, eax
	cmp	qword ptr [rdx + 8*rsi + 16], 0
	setne	al
	mov	qword ptr [rcx + 8*rsi + 16], rax
	xor	eax, eax
	cmp	qword ptr [rdx + 8*rsi + 24], 0
	setne	al
	mov	qword ptr [rcx + 8*rsi + 24], rax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_574
	jmp	.LBB3_662
.LBB3_89:
	cmp	edi, 7
	je	.LBB3_157
# %bb.90:
	cmp	edi, 8
	jne	.LBB3_662
# %bb.91:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.92:
	mov	r9d, r8d
	cmp	r8d, 4
	jae	.LBB3_225
# %bb.93:
	xor	edx, edx
	jmp	.LBB3_341
.LBB3_94:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.95:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB3_96
# %bb.175:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB3_277
# %bb.176:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB3_277
.LBB3_96:
	xor	esi, esi
.LBB3_518:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_520
	.p2align	4, 0x90
.LBB3_519:                              # =>This Inner Loop Header: Depth=1
	movzx	r10d, byte ptr [rdx + rsi]
	xor	eax, eax
	sub	al, r10b
	mov	byte ptr [rcx + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_519
.LBB3_520:
	cmp	r8, 3
	jb	.LBB3_662
	.p2align	4, 0x90
.LBB3_521:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	sub	al, byte ptr [rdx + rsi]
	mov	byte ptr [rcx + rsi], al
	xor	eax, eax
	sub	al, byte ptr [rdx + rsi + 1]
	mov	byte ptr [rcx + rsi + 1], al
	xor	eax, eax
	sub	al, byte ptr [rdx + rsi + 2]
	mov	byte ptr [rcx + rsi + 2], al
	movzx	eax, byte ptr [rdx + rsi + 3]
	xor	edi, edi
	sub	dil, al
	mov	byte ptr [rcx + rsi + 3], dil
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_521
	jmp	.LBB3_662
.LBB3_97:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.98:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB3_99
# %bb.178:
	lea	rax, [rdx + 2*r9]
	cmp	rax, rcx
	jbe	.LBB3_280
# %bb.179:
	lea	rax, [rcx + 2*r9]
	cmp	rax, rdx
	jbe	.LBB3_280
.LBB3_99:
	xor	esi, esi
.LBB3_460:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_462
	.p2align	4, 0x90
.LBB3_461:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	sub	ax, word ptr [rdx + 2*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_461
.LBB3_462:
	cmp	r8, 3
	jb	.LBB3_662
	.p2align	4, 0x90
.LBB3_463:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	sub	ax, word ptr [rdx + 2*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	xor	eax, eax
	sub	ax, word ptr [rdx + 2*rsi + 2]
	mov	word ptr [rcx + 2*rsi + 2], ax
	xor	eax, eax
	sub	ax, word ptr [rdx + 2*rsi + 4]
	mov	word ptr [rcx + 2*rsi + 4], ax
	xor	eax, eax
	sub	ax, word ptr [rdx + 2*rsi + 6]
	mov	word ptr [rcx + 2*rsi + 6], ax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_463
	jmp	.LBB3_662
.LBB3_100:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.101:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB3_102
# %bb.181:
	lea	rax, [rdx + 2*r9]
	cmp	rax, rcx
	jbe	.LBB3_283
# %bb.182:
	lea	rax, [rcx + 2*r9]
	cmp	rax, rdx
	jbe	.LBB3_283
.LBB3_102:
	xor	esi, esi
.LBB3_426:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_428
	.p2align	4, 0x90
.LBB3_427:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 2*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_427
.LBB3_428:
	cmp	r8, 3
	jb	.LBB3_662
	.p2align	4, 0x90
.LBB3_429:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 2*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	movzx	eax, word ptr [rdx + 2*rsi + 2]
	mov	word ptr [rcx + 2*rsi + 2], ax
	movzx	eax, word ptr [rdx + 2*rsi + 4]
	mov	word ptr [rcx + 2*rsi + 4], ax
	movzx	eax, word ptr [rdx + 2*rsi + 6]
	mov	word ptr [rcx + 2*rsi + 6], ax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_429
	jmp	.LBB3_662
.LBB3_103:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.104:
	mov	r9d, r8d
	cmp	r8d, 8
	jb	.LBB3_105
# %bb.184:
	lea	rax, [rdx + 2*r9]
	cmp	rax, rcx
	jbe	.LBB3_285
# %bb.185:
	lea	rax, [rcx + 2*r9]
	cmp	rax, rdx
	jbe	.LBB3_285
.LBB3_105:
	xor	esi, esi
.LBB3_468:
	mov	rax, rsi
	not	rax
	test	r9b, 1
	je	.LBB3_470
# %bb.469:
	movsx	edi, word ptr [rdx + 2*rsi]
	mov	r8d, edi
	sar	r8d, 15
	add	edi, r8d
	xor	edi, r8d
	mov	word ptr [rcx + 2*rsi], di
	or	rsi, 1
.LBB3_470:
	add	rax, r9
	je	.LBB3_662
	.p2align	4, 0x90
.LBB3_471:                              # =>This Inner Loop Header: Depth=1
	movsx	eax, word ptr [rdx + 2*rsi]
	mov	edi, eax
	sar	edi, 15
	add	eax, edi
	xor	eax, edi
	mov	word ptr [rcx + 2*rsi], ax
	movsx	eax, word ptr [rdx + 2*rsi + 2]
	mov	edi, eax
	sar	edi, 15
	add	eax, edi
	xor	eax, edi
	mov	word ptr [rcx + 2*rsi + 2], ax
	add	rsi, 2
	cmp	r9, rsi
	jne	.LBB3_471
	jmp	.LBB3_662
.LBB3_106:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.107:
	mov	r9d, r8d
	cmp	r8d, 4
	jb	.LBB3_108
# %bb.187:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB3_288
# %bb.188:
	lea	rax, [rcx + 8*r9]
	cmp	rax, rdx
	jbe	.LBB3_288
.LBB3_108:
	xor	esi, esi
.LBB3_476:
	mov	rax, rsi
	not	rax
	test	r9b, 1
	je	.LBB3_478
# %bb.477:
	mov	r8, qword ptr [rdx + 8*rsi]
	mov	rdi, r8
	neg	rdi
	cmovl	rdi, r8
	mov	qword ptr [rcx + 8*rsi], rdi
	or	rsi, 1
.LBB3_478:
	add	rax, r9
	je	.LBB3_662
	.p2align	4, 0x90
.LBB3_479:                              # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rdx + 8*rsi]
	mov	rdi, rax
	neg	rdi
	cmovl	rdi, rax
	mov	qword ptr [rcx + 8*rsi], rdi
	mov	rax, qword ptr [rdx + 8*rsi + 8]
	mov	rdi, rax
	neg	rdi
	cmovl	rdi, rax
	mov	qword ptr [rcx + 8*rsi + 8], rdi
	add	rsi, 2
	cmp	r9, rsi
	jne	.LBB3_479
	jmp	.LBB3_662
.LBB3_109:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.110:
	mov	r9d, r8d
	cmp	r8d, 8
	jb	.LBB3_111
# %bb.190:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB3_291
# %bb.191:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB3_291
.LBB3_111:
	xor	esi, esi
.LBB3_484:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_487
# %bb.485:
	mov	r10d, 2147483647
	.p2align	4, 0x90
.LBB3_486:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 4*rsi]
	and	eax, r10d
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_486
.LBB3_487:
	cmp	r8, 3
	jb	.LBB3_662
# %bb.488:
	mov	eax, 2147483647
	.p2align	4, 0x90
.LBB3_489:                              # =>This Inner Loop Header: Depth=1
	mov	edi, dword ptr [rdx + 4*rsi]
	and	edi, eax
	mov	dword ptr [rcx + 4*rsi], edi
	mov	edi, dword ptr [rdx + 4*rsi + 4]
	and	edi, eax
	mov	dword ptr [rcx + 4*rsi + 4], edi
	mov	edi, dword ptr [rdx + 4*rsi + 8]
	and	edi, eax
	mov	dword ptr [rcx + 4*rsi + 8], edi
	mov	edi, dword ptr [rdx + 4*rsi + 12]
	and	edi, eax
	mov	dword ptr [rcx + 4*rsi + 12], edi
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_489
	jmp	.LBB3_662
.LBB3_112:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.113:
	mov	r9d, r8d
	cmp	r8d, 4
	jb	.LBB3_114
# %bb.193:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB3_294
# %bb.194:
	lea	rax, [rcx + 8*r9]
	cmp	rax, rdx
	jbe	.LBB3_294
.LBB3_114:
	xor	esi, esi
.LBB3_494:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_496
	.p2align	4, 0x90
.LBB3_495:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	sub	rax, qword ptr [rdx + 8*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_495
.LBB3_496:
	cmp	r8, 3
	jb	.LBB3_662
	.p2align	4, 0x90
.LBB3_497:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	sub	rax, qword ptr [rdx + 8*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	xor	eax, eax
	sub	rax, qword ptr [rdx + 8*rsi + 8]
	mov	qword ptr [rcx + 8*rsi + 8], rax
	xor	eax, eax
	sub	rax, qword ptr [rdx + 8*rsi + 16]
	mov	qword ptr [rcx + 8*rsi + 16], rax
	xor	eax, eax
	sub	rax, qword ptr [rdx + 8*rsi + 24]
	mov	qword ptr [rcx + 8*rsi + 24], rax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_497
	jmp	.LBB3_662
.LBB3_115:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.116:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB3_117
# %bb.196:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB3_297
# %bb.197:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB3_297
.LBB3_117:
	xor	esi, esi
.LBB3_436:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_438
	.p2align	4, 0x90
.LBB3_437:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	mov	byte ptr [rcx + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_437
.LBB3_438:
	cmp	r8, 3
	jb	.LBB3_662
	.p2align	4, 0x90
.LBB3_439:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	mov	byte ptr [rcx + rsi], al
	movzx	eax, byte ptr [rdx + rsi + 1]
	mov	byte ptr [rcx + rsi + 1], al
	movzx	eax, byte ptr [rdx + rsi + 2]
	mov	byte ptr [rcx + rsi + 2], al
	movzx	eax, byte ptr [rdx + rsi + 3]
	mov	byte ptr [rcx + rsi + 3], al
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_439
	jmp	.LBB3_662
.LBB3_118:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.119:
	mov	r9d, r8d
	cmp	r8d, 8
	jb	.LBB3_120
# %bb.199:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB3_299
# %bb.200:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB3_299
.LBB3_120:
	xor	esi, esi
.LBB3_502:
	mov	rax, rsi
	not	rax
	test	r9b, 1
	je	.LBB3_504
# %bb.503:
	mov	r8d, dword ptr [rdx + 4*rsi]
	mov	edi, r8d
	neg	edi
	cmovl	edi, r8d
	mov	dword ptr [rcx + 4*rsi], edi
	or	rsi, 1
.LBB3_504:
	add	rax, r9
	je	.LBB3_662
	.p2align	4, 0x90
.LBB3_505:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 4*rsi]
	mov	edi, eax
	neg	edi
	cmovl	edi, eax
	mov	dword ptr [rcx + 4*rsi], edi
	mov	eax, dword ptr [rdx + 4*rsi + 4]
	mov	edi, eax
	neg	edi
	cmovl	edi, eax
	mov	dword ptr [rcx + 4*rsi + 4], edi
	add	rsi, 2
	cmp	r9, rsi
	jne	.LBB3_505
	jmp	.LBB3_662
.LBB3_121:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.122:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB3_123
# %bb.227:
	lea	rax, [rdx + 2*r9]
	cmp	rax, rcx
	jbe	.LBB3_342
# %bb.228:
	lea	rax, [rcx + 2*r9]
	cmp	rax, rdx
	jbe	.LBB3_342
.LBB3_123:
	xor	esi, esi
.LBB3_579:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_581
.LBB3_580:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	cmp	word ptr [rdx + 2*rsi], 0
	setne	al
	mov	word ptr [rcx + 2*rsi], ax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_580
.LBB3_581:
	cmp	r8, 3
	jb	.LBB3_662
.LBB3_582:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	cmp	word ptr [rdx + 2*rsi], 0
	setne	al
	mov	word ptr [rcx + 2*rsi], ax
	xor	eax, eax
	cmp	word ptr [rdx + 2*rsi + 2], 0
	setne	al
	mov	word ptr [rcx + 2*rsi + 2], ax
	xor	eax, eax
	cmp	word ptr [rdx + 2*rsi + 4], 0
	setne	al
	mov	word ptr [rcx + 2*rsi + 4], ax
	xor	eax, eax
	cmp	word ptr [rdx + 2*rsi + 6], 0
	setne	al
	mov	word ptr [rcx + 2*rsi + 6], ax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_582
	jmp	.LBB3_662
.LBB3_124:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.125:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB3_126
# %bb.230:
	lea	rax, [rdx + 2*r9]
	cmp	rax, rcx
	jbe	.LBB3_345
# %bb.231:
	lea	rax, [rcx + 2*r9]
	cmp	rax, rdx
	jbe	.LBB3_345
.LBB3_126:
	xor	esi, esi
.LBB3_587:
	mov	rax, rsi
	not	rax
	test	r9b, 1
	je	.LBB3_589
# %bb.588:
	movzx	r8d, word ptr [rdx + 2*rsi]
	xor	r10d, r10d
	test	r8w, r8w
	setne	r10b
	neg	r10d
	test	r8w, r8w
	mov	edi, 1
	cmovle	edi, r10d
	mov	word ptr [rcx + 2*rsi], di
	or	rsi, 1
.LBB3_589:
	add	rax, r9
	je	.LBB3_662
# %bb.590:
	mov	r8d, 1
.LBB3_591:                              # =>This Inner Loop Header: Depth=1
	movzx	edi, word ptr [rdx + 2*rsi]
	xor	eax, eax
	test	di, di
	setne	al
	neg	eax
	test	di, di
	cmovg	eax, r8d
	mov	word ptr [rcx + 2*rsi], ax
	movzx	eax, word ptr [rdx + 2*rsi + 2]
	xor	edi, edi
	test	ax, ax
	setne	dil
	neg	edi
	test	ax, ax
	cmovg	edi, r8d
	mov	word ptr [rcx + 2*rsi + 2], di
	add	rsi, 2
	cmp	r9, rsi
	jne	.LBB3_591
	jmp	.LBB3_662
.LBB3_127:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.128:
	mov	r9d, r8d
	cmp	r8d, 16
	jae	.LBB3_233
# %bb.129:
	xor	edx, edx
	jmp	.LBB3_354
.LBB3_130:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.131:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB3_132
# %bb.235:
	lea	rax, [rdx + 2*r9]
	cmp	rax, rcx
	jbe	.LBB3_355
# %bb.236:
	lea	rax, [rcx + 2*r9]
	cmp	rax, rdx
	jbe	.LBB3_355
.LBB3_132:
	xor	esi, esi
.LBB3_596:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_598
.LBB3_597:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	sub	ax, word ptr [rdx + 2*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_597
.LBB3_598:
	cmp	r8, 3
	jb	.LBB3_662
.LBB3_599:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	sub	ax, word ptr [rdx + 2*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	xor	eax, eax
	sub	ax, word ptr [rdx + 2*rsi + 2]
	mov	word ptr [rcx + 2*rsi + 2], ax
	xor	eax, eax
	sub	ax, word ptr [rdx + 2*rsi + 4]
	mov	word ptr [rcx + 2*rsi + 4], ax
	xor	eax, eax
	sub	ax, word ptr [rdx + 2*rsi + 6]
	mov	word ptr [rcx + 2*rsi + 6], ax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_599
	jmp	.LBB3_662
.LBB3_133:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.134:
	mov	r9d, r8d
	cmp	r8d, 4
	jb	.LBB3_135
# %bb.238:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB3_358
# %bb.239:
	lea	rax, [rcx + 8*r9]
	cmp	rax, rdx
	jbe	.LBB3_358
.LBB3_135:
	xor	esi, esi
.LBB3_604:
	mov	rax, rsi
	not	rax
	test	r9b, 1
	je	.LBB3_606
# %bb.605:
	mov	r8, qword ptr [rdx + 8*rsi]
	xor	r10d, r10d
	test	r8, r8
	setne	r10b
	neg	r10
	test	r8, r8
	mov	edi, 1
	cmovle	rdi, r10
	mov	qword ptr [rcx + 8*rsi], rdi
	or	rsi, 1
.LBB3_606:
	add	rax, r9
	je	.LBB3_662
# %bb.607:
	mov	r8d, 1
.LBB3_608:                              # =>This Inner Loop Header: Depth=1
	mov	rdi, qword ptr [rdx + 8*rsi]
	xor	eax, eax
	test	rdi, rdi
	setne	al
	neg	rax
	test	rdi, rdi
	cmovg	rax, r8
	mov	qword ptr [rcx + 8*rsi], rax
	mov	rax, qword ptr [rdx + 8*rsi + 8]
	xor	edi, edi
	test	rax, rax
	setne	dil
	neg	rdi
	test	rax, rax
	cmovg	rdi, r8
	mov	qword ptr [rcx + 8*rsi + 8], rdi
	add	rsi, 2
	cmp	r9, rsi
	jne	.LBB3_608
	jmp	.LBB3_662
.LBB3_136:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.137:
	mov	eax, r8d
	cmp	r8d, 8
	jb	.LBB3_138
# %bb.241:
	lea	rsi, [rdx + 4*rax]
	cmp	rsi, rcx
	jbe	.LBB3_361
# %bb.242:
	lea	rsi, [rcx + 4*rax]
	cmp	rsi, rdx
	jbe	.LBB3_361
.LBB3_138:
	xor	esi, esi
.LBB3_364:
	mov	r8, rsi
	not	r8
	test	al, 1
	je	.LBB3_368
# %bb.365:
	movss	xmm0, dword ptr [rdx + 4*rsi]   # xmm0 = mem[0],zero,zero,zero
	ucomiss	xmm0, xmm0
	jp	.LBB3_367
# %bb.366:
	movmskps	edi, xmm0
	and	edi, 1
	neg	edi
	or	edi, 1
	xorps	xmm1, xmm1
	cvtsi2ss	xmm1, edi
	xorps	xmm2, xmm2
	cmpeqss	xmm2, xmm0
	andnps	xmm2, xmm1
	movaps	xmm0, xmm2
.LBB3_367:
	movss	dword ptr [rcx + 4*rsi], xmm0
	or	rsi, 1
.LBB3_368:
	add	r8, rax
	je	.LBB3_662
# %bb.369:
	xorps	xmm0, xmm0
.LBB3_370:                              # =>This Inner Loop Header: Depth=1
	movss	xmm1, dword ptr [rdx + 4*rsi]   # xmm1 = mem[0],zero,zero,zero
	ucomiss	xmm1, xmm1
	jp	.LBB3_372
# %bb.371:                              #   in Loop: Header=BB3_370 Depth=1
	movmskps	edi, xmm1
	and	edi, 1
	neg	edi
	or	edi, 1
	xorps	xmm2, xmm2
	cvtsi2ss	xmm2, edi
	cmpeqss	xmm1, xmm0
	andnps	xmm1, xmm2
.LBB3_372:                              #   in Loop: Header=BB3_370 Depth=1
	movss	dword ptr [rcx + 4*rsi], xmm1
	movss	xmm1, dword ptr [rdx + 4*rsi + 4] # xmm1 = mem[0],zero,zero,zero
	ucomiss	xmm1, xmm1
	jp	.LBB3_374
# %bb.373:                              #   in Loop: Header=BB3_370 Depth=1
	movmskps	edi, xmm1
	and	edi, 1
	neg	edi
	or	edi, 1
	xorps	xmm2, xmm2
	cvtsi2ss	xmm2, edi
	cmpeqss	xmm1, xmm0
	andnps	xmm1, xmm2
.LBB3_374:                              #   in Loop: Header=BB3_370 Depth=1
	movss	dword ptr [rcx + 4*rsi + 4], xmm1
	add	rsi, 2
	cmp	rax, rsi
	jne	.LBB3_370
	jmp	.LBB3_662
.LBB3_139:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.140:
	mov	r9d, r8d
	cmp	r8d, 4
	jb	.LBB3_141
# %bb.244:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB3_375
# %bb.245:
	lea	rax, [rcx + 8*r9]
	cmp	rax, rdx
	jbe	.LBB3_375
.LBB3_141:
	xor	esi, esi
.LBB3_613:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_615
.LBB3_614:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	sub	rax, qword ptr [rdx + 8*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_614
.LBB3_615:
	cmp	r8, 3
	jb	.LBB3_662
.LBB3_616:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	sub	rax, qword ptr [rdx + 8*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	xor	eax, eax
	sub	rax, qword ptr [rdx + 8*rsi + 8]
	mov	qword ptr [rcx + 8*rsi + 8], rax
	xor	eax, eax
	sub	rax, qword ptr [rdx + 8*rsi + 16]
	mov	qword ptr [rcx + 8*rsi + 16], rax
	xor	eax, eax
	sub	rax, qword ptr [rdx + 8*rsi + 24]
	mov	qword ptr [rcx + 8*rsi + 24], rax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_616
	jmp	.LBB3_662
.LBB3_142:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.143:
	mov	r9d, r8d
	cmp	r8d, 8
	jb	.LBB3_144
# %bb.247:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB3_378
# %bb.248:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB3_378
.LBB3_144:
	xor	esi, esi
.LBB3_621:
	mov	rax, rsi
	not	rax
	add	rax, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_624
# %bb.622:
	movapd	xmm0, xmmword ptr [rip + .LCPI3_7] # xmm0 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
.LBB3_623:                              # =>This Inner Loop Header: Depth=1
	movss	xmm1, dword ptr [rdx + 4*rsi]   # xmm1 = mem[0],zero,zero,zero
	xorpd	xmm1, xmm0
	movss	dword ptr [rcx + 4*rsi], xmm1
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_623
.LBB3_624:
	cmp	rax, 3
	jb	.LBB3_662
# %bb.625:
	movapd	xmm0, xmmword ptr [rip + .LCPI3_7] # xmm0 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
.LBB3_626:                              # =>This Inner Loop Header: Depth=1
	movss	xmm1, dword ptr [rdx + 4*rsi]   # xmm1 = mem[0],zero,zero,zero
	xorpd	xmm1, xmm0
	movss	dword ptr [rcx + 4*rsi], xmm1
	movss	xmm1, dword ptr [rdx + 4*rsi + 4] # xmm1 = mem[0],zero,zero,zero
	xorpd	xmm1, xmm0
	movss	dword ptr [rcx + 4*rsi + 4], xmm1
	movss	xmm1, dword ptr [rdx + 4*rsi + 8] # xmm1 = mem[0],zero,zero,zero
	xorpd	xmm1, xmm0
	movss	dword ptr [rcx + 4*rsi + 8], xmm1
	movss	xmm1, dword ptr [rdx + 4*rsi + 12] # xmm1 = mem[0],zero,zero,zero
	xorpd	xmm1, xmm0
	movss	dword ptr [rcx + 4*rsi + 12], xmm1
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_626
	jmp	.LBB3_662
.LBB3_145:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.146:
	mov	r9d, r8d
	cmp	r8d, 8
	jb	.LBB3_147
# %bb.250:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB3_381
# %bb.251:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB3_381
.LBB3_147:
	xor	esi, esi
.LBB3_631:
	mov	rax, rsi
	not	rax
	add	rax, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_634
# %bb.632:
	movapd	xmm0, xmmword ptr [rip + .LCPI3_7] # xmm0 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
.LBB3_633:                              # =>This Inner Loop Header: Depth=1
	movss	xmm1, dword ptr [rdx + 4*rsi]   # xmm1 = mem[0],zero,zero,zero
	xorpd	xmm1, xmm0
	movss	dword ptr [rcx + 4*rsi], xmm1
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_633
.LBB3_634:
	cmp	rax, 3
	jb	.LBB3_662
# %bb.635:
	movapd	xmm0, xmmword ptr [rip + .LCPI3_7] # xmm0 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
.LBB3_636:                              # =>This Inner Loop Header: Depth=1
	movss	xmm1, dword ptr [rdx + 4*rsi]   # xmm1 = mem[0],zero,zero,zero
	xorpd	xmm1, xmm0
	movss	dword ptr [rcx + 4*rsi], xmm1
	movss	xmm1, dword ptr [rdx + 4*rsi + 4] # xmm1 = mem[0],zero,zero,zero
	xorpd	xmm1, xmm0
	movss	dword ptr [rcx + 4*rsi + 4], xmm1
	movss	xmm1, dword ptr [rdx + 4*rsi + 8] # xmm1 = mem[0],zero,zero,zero
	xorpd	xmm1, xmm0
	movss	dword ptr [rcx + 4*rsi + 8], xmm1
	movss	xmm1, dword ptr [rdx + 4*rsi + 12] # xmm1 = mem[0],zero,zero,zero
	xorpd	xmm1, xmm0
	movss	dword ptr [rcx + 4*rsi + 12], xmm1
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_636
	jmp	.LBB3_662
.LBB3_148:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.149:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB3_150
# %bb.253:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB3_384
# %bb.254:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB3_384
.LBB3_150:
	xor	esi, esi
.LBB3_641:
	mov	rax, rsi
	not	rax
	add	rax, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_643
.LBB3_642:                              # =>This Inner Loop Header: Depth=1
	cmp	byte ptr [rdx + rsi], 0
	setne	byte ptr [rcx + rsi]
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_642
.LBB3_643:
	cmp	rax, 3
	jb	.LBB3_662
.LBB3_644:                              # =>This Inner Loop Header: Depth=1
	cmp	byte ptr [rdx + rsi], 0
	setne	byte ptr [rcx + rsi]
	cmp	byte ptr [rdx + rsi + 1], 0
	setne	byte ptr [rcx + rsi + 1]
	cmp	byte ptr [rdx + rsi + 2], 0
	setne	byte ptr [rcx + rsi + 2]
	cmp	byte ptr [rdx + rsi + 3], 0
	setne	byte ptr [rcx + rsi + 3]
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_644
	jmp	.LBB3_662
.LBB3_151:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.152:
	mov	r9d, r8d
	cmp	r8d, 32
	jae	.LBB3_256
# %bb.153:
	xor	edx, edx
	jmp	.LBB3_393
.LBB3_154:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.155:
	mov	r9d, r8d
	cmp	r8d, 8
	jb	.LBB3_156
# %bb.258:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB3_394
# %bb.259:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB3_394
.LBB3_156:
	xor	esi, esi
.LBB3_649:
	mov	rax, rsi
	not	rax
	test	r9b, 1
	je	.LBB3_651
# %bb.650:
	mov	r8d, dword ptr [rdx + 4*rsi]
	xor	r10d, r10d
	test	r8d, r8d
	setne	r10b
	neg	r10d
	test	r8d, r8d
	mov	edi, 1
	cmovle	edi, r10d
	mov	dword ptr [rcx + 4*rsi], edi
	or	rsi, 1
.LBB3_651:
	add	rax, r9
	je	.LBB3_662
# %bb.652:
	mov	r8d, 1
.LBB3_653:                              # =>This Inner Loop Header: Depth=1
	mov	edi, dword ptr [rdx + 4*rsi]
	xor	eax, eax
	test	edi, edi
	setne	al
	neg	eax
	test	edi, edi
	cmovg	eax, r8d
	mov	dword ptr [rcx + 4*rsi], eax
	mov	eax, dword ptr [rdx + 4*rsi + 4]
	xor	edi, edi
	test	eax, eax
	setne	dil
	neg	edi
	test	eax, eax
	cmovg	edi, r8d
	mov	dword ptr [rcx + 4*rsi + 4], edi
	add	rsi, 2
	cmp	r9, rsi
	jne	.LBB3_653
	jmp	.LBB3_662
.LBB3_157:
	test	r8d, r8d
	jle	.LBB3_662
# %bb.158:
	mov	r9d, r8d
	cmp	r8d, 8
	jb	.LBB3_159
# %bb.261:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB3_397
# %bb.262:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB3_397
.LBB3_159:
	xor	esi, esi
.LBB3_658:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB3_660
.LBB3_659:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	sub	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB3_659
.LBB3_660:
	cmp	r8, 3
	jb	.LBB3_662
.LBB3_661:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	sub	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	xor	eax, eax
	sub	eax, dword ptr [rdx + 4*rsi + 4]
	mov	dword ptr [rcx + 4*rsi + 4], eax
	xor	eax, eax
	sub	eax, dword ptr [rdx + 4*rsi + 8]
	mov	dword ptr [rcx + 4*rsi + 8], eax
	xor	eax, eax
	sub	eax, dword ptr [rdx + 4*rsi + 12]
	mov	dword ptr [rcx + 4*rsi + 12], eax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB3_661
	jmp	.LBB3_662
.LBB3_264:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB3_506
# %bb.265:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB3_266:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm0, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	pxor	xmm2, xmm2
	psubd	xmm2, xmm0
	pxor	xmm0, xmm0
	psubd	xmm0, xmm1
	movdqu	xmmword ptr [rcx + 4*rdi], xmm2
	movdqu	xmmword ptr [rcx + 4*rdi + 16], xmm0
	movdqu	xmm0, xmmword ptr [rdx + 4*rdi + 32]
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 48]
	pxor	xmm2, xmm2
	psubd	xmm2, xmm0
	pxor	xmm0, xmm0
	psubd	xmm0, xmm1
	movdqu	xmmword ptr [rcx + 4*rdi + 32], xmm2
	movdqu	xmmword ptr [rcx + 4*rdi + 48], xmm0
	add	rdi, 16
	add	rax, 2
	jne	.LBB3_266
	jmp	.LBB3_507
.LBB3_267:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	rdi, rax
	shr	rdi, 3
	add	rdi, 1
	mov	r8d, edi
	and	r8d, 3
	cmp	rax, 24
	jae	.LBB3_400
# %bb.268:
	xor	eax, eax
	jmp	.LBB3_402
.LBB3_205:
	mov	edx, r9d
	and	edx, -8
	lea	rax, [rdx - 8]
	mov	rdi, rax
	shr	rdi, 3
	add	rdi, 1
	mov	esi, edi
	and	esi, 7
	cmp	rax, 56
	jae	.LBB3_305
# %bb.206:
	xor	eax, eax
	jmp	.LBB3_307
.LBB3_269:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r8, rax
	shr	r8, 2
	add	r8, 1
	test	rax, rax
	je	.LBB3_440
# %bb.270:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	movapd	xmm0, xmmword ptr [rip + .LCPI3_8] # xmm0 = [9223372036854775807,9223372036854775807]
.LBB3_271:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm1, xmmword ptr [rdx + 8*rdi]
	movupd	xmm2, xmmword ptr [rdx + 8*rdi + 16]
	andpd	xmm1, xmm0
	andpd	xmm2, xmm0
	movupd	xmmword ptr [rcx + 8*rdi], xmm1
	movupd	xmmword ptr [rcx + 8*rdi + 16], xmm2
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 32]
	movupd	xmm2, xmmword ptr [rdx + 8*rdi + 48]
	andpd	xmm1, xmm0
	andpd	xmm2, xmm0
	movupd	xmmword ptr [rcx + 8*rdi + 32], xmm1
	movupd	xmmword ptr [rcx + 8*rdi + 48], xmm2
	add	rdi, 8
	add	rax, 2
	jne	.LBB3_271
	jmp	.LBB3_441
.LBB3_272:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB3_448
# %bb.273:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	movdqa	xmm8, xmmword ptr [rip + .LCPI3_10] # xmm8 = [255,0,0,0,255,0,0,0,255,0,0,0,255,0,0,0]
.LBB3_274:                              # =>This Inner Loop Header: Depth=1
	pmovsxbd	xmm4, dword ptr [rdx + rdi + 12]
	pmovsxbd	xmm1, dword ptr [rdx + rdi + 8]
	pmovsxbd	xmm3, dword ptr [rdx + rdi + 4]
	pmovsxbd	xmm2, dword ptr [rdx + rdi]
	movdqa	xmm5, xmm2
	psrad	xmm5, 7
	movdqa	xmm6, xmm3
	psrad	xmm6, 7
	movdqa	xmm7, xmm1
	psrad	xmm7, 7
	movdqa	xmm0, xmm4
	psrad	xmm0, 7
	paddd	xmm4, xmm0
	paddd	xmm1, xmm7
	paddd	xmm3, xmm6
	paddd	xmm2, xmm5
	pxor	xmm2, xmm5
	pxor	xmm3, xmm6
	pxor	xmm1, xmm7
	pxor	xmm4, xmm0
	pand	xmm4, xmm8
	pand	xmm1, xmm8
	packusdw	xmm1, xmm4
	pand	xmm3, xmm8
	pand	xmm2, xmm8
	packusdw	xmm2, xmm3
	packuswb	xmm2, xmm1
	movdqu	xmmword ptr [rcx + rdi], xmm2
	pmovsxbd	xmm4, dword ptr [rdx + rdi + 28]
	pmovsxbd	xmm1, dword ptr [rdx + rdi + 24]
	pmovsxbd	xmm3, dword ptr [rdx + rdi + 20]
	pmovsxbd	xmm2, dword ptr [rdx + rdi + 16]
	movdqa	xmm0, xmm2
	psrad	xmm0, 7
	movdqa	xmm5, xmm3
	psrad	xmm5, 7
	movdqa	xmm6, xmm1
	psrad	xmm6, 7
	movdqa	xmm7, xmm4
	psrad	xmm7, 7
	paddd	xmm4, xmm7
	paddd	xmm1, xmm6
	paddd	xmm3, xmm5
	paddd	xmm2, xmm0
	pxor	xmm2, xmm0
	pxor	xmm3, xmm5
	pxor	xmm1, xmm6
	pxor	xmm4, xmm7
	pand	xmm4, xmm8
	pand	xmm1, xmm8
	packusdw	xmm1, xmm4
	pand	xmm3, xmm8
	pand	xmm2, xmm8
	packusdw	xmm2, xmm3
	packuswb	xmm2, xmm1
	movdqu	xmmword ptr [rcx + rdi + 16], xmm2
	add	rdi, 32
	add	rax, 2
	jne	.LBB3_274
	jmp	.LBB3_449
.LBB3_275:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	rdi, rax
	shr	rdi, 2
	add	rdi, 1
	mov	r8d, edi
	and	r8d, 3
	cmp	rax, 12
	jae	.LBB3_410
# %bb.276:
	xor	eax, eax
	jmp	.LBB3_412
.LBB3_225:
	mov	edx, r9d
	and	edx, -4
	lea	rax, [rdx - 4]
	mov	rdi, rax
	shr	rdi, 2
	add	rdi, 1
	mov	esi, edi
	and	esi, 7
	cmp	rax, 28
	jae	.LBB3_335
# %bb.226:
	xor	eax, eax
	jmp	.LBB3_337
.LBB3_277:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB3_514
# %bb.278:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB3_279:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm0, xmmword ptr [rdx + rdi]
	movdqu	xmm1, xmmword ptr [rdx + rdi + 16]
	pxor	xmm2, xmm2
	psubb	xmm2, xmm0
	pxor	xmm0, xmm0
	psubb	xmm0, xmm1
	movdqu	xmmword ptr [rcx + rdi], xmm2
	movdqu	xmmword ptr [rcx + rdi + 16], xmm0
	movdqu	xmm0, xmmword ptr [rdx + rdi + 32]
	movdqu	xmm1, xmmword ptr [rdx + rdi + 48]
	pxor	xmm2, xmm2
	psubb	xmm2, xmm0
	pxor	xmm0, xmm0
	psubb	xmm0, xmm1
	movdqu	xmmword ptr [rcx + rdi + 32], xmm2
	movdqu	xmmword ptr [rcx + rdi + 48], xmm0
	add	rdi, 64
	add	rax, 2
	jne	.LBB3_279
	jmp	.LBB3_515
.LBB3_280:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB3_456
# %bb.281:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB3_282:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm0, xmmword ptr [rdx + 2*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi + 16]
	pxor	xmm2, xmm2
	psubw	xmm2, xmm0
	pxor	xmm0, xmm0
	psubw	xmm0, xmm1
	movdqu	xmmword ptr [rcx + 2*rdi], xmm2
	movdqu	xmmword ptr [rcx + 2*rdi + 16], xmm0
	movdqu	xmm0, xmmword ptr [rdx + 2*rdi + 32]
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi + 48]
	pxor	xmm2, xmm2
	psubw	xmm2, xmm0
	pxor	xmm0, xmm0
	psubw	xmm0, xmm1
	movdqu	xmmword ptr [rcx + 2*rdi + 32], xmm2
	movdqu	xmmword ptr [rcx + 2*rdi + 48], xmm0
	add	rdi, 32
	add	rax, 2
	jne	.LBB3_282
	jmp	.LBB3_457
.LBB3_283:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	rdi, rax
	shr	rdi, 4
	add	rdi, 1
	mov	r8d, edi
	and	r8d, 3
	cmp	rax, 48
	jae	.LBB3_420
# %bb.284:
	xor	eax, eax
	jmp	.LBB3_422
.LBB3_285:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB3_464
# %bb.286:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	pxor	xmm0, xmm0
.LBB3_287:                              # =>This Inner Loop Header: Depth=1
	pmovsxwd	xmm1, qword ptr [rdx + 2*rdi + 8]
	pmovsxwd	xmm2, qword ptr [rdx + 2*rdi]
	movdqa	xmm3, xmm2
	psrad	xmm3, 15
	movdqa	xmm4, xmm1
	psrad	xmm4, 15
	paddd	xmm1, xmm4
	paddd	xmm2, xmm3
	pxor	xmm2, xmm3
	pxor	xmm1, xmm4
	pblendw	xmm1, xmm0, 170                 # xmm1 = xmm1[0],xmm0[1],xmm1[2],xmm0[3],xmm1[4],xmm0[5],xmm1[6],xmm0[7]
	pblendw	xmm2, xmm0, 170                 # xmm2 = xmm2[0],xmm0[1],xmm2[2],xmm0[3],xmm2[4],xmm0[5],xmm2[6],xmm0[7]
	packusdw	xmm2, xmm1
	movdqu	xmmword ptr [rcx + 2*rdi], xmm2
	pmovsxwd	xmm1, qword ptr [rdx + 2*rdi + 24]
	pmovsxwd	xmm2, qword ptr [rdx + 2*rdi + 16]
	movdqa	xmm3, xmm2
	psrad	xmm3, 15
	movdqa	xmm4, xmm1
	psrad	xmm4, 15
	paddd	xmm1, xmm4
	paddd	xmm2, xmm3
	pxor	xmm2, xmm3
	pxor	xmm1, xmm4
	pblendw	xmm1, xmm0, 170                 # xmm1 = xmm1[0],xmm0[1],xmm1[2],xmm0[3],xmm1[4],xmm0[5],xmm1[6],xmm0[7]
	pblendw	xmm2, xmm0, 170                 # xmm2 = xmm2[0],xmm0[1],xmm2[2],xmm0[3],xmm2[4],xmm0[5],xmm2[6],xmm0[7]
	packusdw	xmm2, xmm1
	movdqu	xmmword ptr [rcx + 2*rdi + 16], xmm2
	add	rdi, 16
	add	rax, 2
	jne	.LBB3_287
	jmp	.LBB3_465
.LBB3_288:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r8, rax
	shr	r8, 2
	add	r8, 1
	test	rax, rax
	je	.LBB3_472
# %bb.289:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB3_290:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 8*rdi + 16]
	pxor	xmm3, xmm3
	psubq	xmm3, xmm1
	movdqa	xmm0, xmm1
	blendvpd	xmm1, xmm3, xmm0
	pxor	xmm3, xmm3
	psubq	xmm3, xmm2
	movdqa	xmm0, xmm2
	blendvpd	xmm2, xmm3, xmm0
	movupd	xmmword ptr [rcx + 8*rdi], xmm1
	movupd	xmmword ptr [rcx + 8*rdi + 16], xmm2
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 32]
	movdqu	xmm2, xmmword ptr [rdx + 8*rdi + 48]
	pxor	xmm3, xmm3
	psubq	xmm3, xmm1
	movdqa	xmm0, xmm1
	blendvpd	xmm1, xmm3, xmm0
	pxor	xmm3, xmm3
	psubq	xmm3, xmm2
	movdqa	xmm0, xmm2
	blendvpd	xmm2, xmm3, xmm0
	movupd	xmmword ptr [rcx + 8*rdi + 32], xmm1
	movupd	xmmword ptr [rcx + 8*rdi + 48], xmm2
	add	rdi, 8
	add	rax, 2
	jne	.LBB3_290
	jmp	.LBB3_473
.LBB3_291:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB3_480
# %bb.292:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	movapd	xmm0, xmmword ptr [rip + .LCPI3_9] # xmm0 = [2147483647,2147483647,2147483647,2147483647]
.LBB3_293:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm1, xmmword ptr [rdx + 4*rdi]
	movupd	xmm2, xmmword ptr [rdx + 4*rdi + 16]
	andpd	xmm1, xmm0
	andpd	xmm2, xmm0
	movupd	xmmword ptr [rcx + 4*rdi], xmm1
	movupd	xmmword ptr [rcx + 4*rdi + 16], xmm2
	movupd	xmm1, xmmword ptr [rdx + 4*rdi + 32]
	movupd	xmm2, xmmword ptr [rdx + 4*rdi + 48]
	andpd	xmm1, xmm0
	andpd	xmm2, xmm0
	movupd	xmmword ptr [rcx + 4*rdi + 32], xmm1
	movupd	xmmword ptr [rcx + 4*rdi + 48], xmm2
	add	rdi, 16
	add	rax, 2
	jne	.LBB3_293
	jmp	.LBB3_481
.LBB3_294:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r8, rax
	shr	r8, 2
	add	r8, 1
	test	rax, rax
	je	.LBB3_490
# %bb.295:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB3_296:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	pxor	xmm2, xmm2
	psubq	xmm2, xmm0
	pxor	xmm0, xmm0
	psubq	xmm0, xmm1
	movdqu	xmmword ptr [rcx + 8*rdi], xmm2
	movdqu	xmmword ptr [rcx + 8*rdi + 16], xmm0
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi + 32]
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 48]
	pxor	xmm2, xmm2
	psubq	xmm2, xmm0
	pxor	xmm0, xmm0
	psubq	xmm0, xmm1
	movdqu	xmmword ptr [rcx + 8*rdi + 32], xmm2
	movdqu	xmmword ptr [rcx + 8*rdi + 48], xmm0
	add	rdi, 8
	add	rax, 2
	jne	.LBB3_296
	jmp	.LBB3_491
.LBB3_297:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	rdi, rax
	shr	rdi, 5
	add	rdi, 1
	mov	r8d, edi
	and	r8d, 3
	cmp	rax, 96
	jae	.LBB3_430
# %bb.298:
	xor	eax, eax
	jmp	.LBB3_432
.LBB3_299:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB3_498
# %bb.300:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB3_301:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm0, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	pabsd	xmm0, xmm0
	pabsd	xmm1, xmm1
	movdqu	xmmword ptr [rcx + 4*rdi], xmm0
	movdqu	xmmword ptr [rcx + 4*rdi + 16], xmm1
	movdqu	xmm0, xmmword ptr [rdx + 4*rdi + 32]
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 48]
	pabsd	xmm0, xmm0
	pabsd	xmm1, xmm1
	movdqu	xmmword ptr [rcx + 4*rdi + 32], xmm0
	movdqu	xmmword ptr [rcx + 4*rdi + 48], xmm1
	add	rdi, 16
	add	rax, 2
	jne	.LBB3_301
	jmp	.LBB3_499
.LBB3_233:
	mov	edx, r9d
	and	edx, -16
	lea	rax, [rdx - 16]
	mov	rdi, rax
	shr	rdi, 4
	add	rdi, 1
	mov	esi, edi
	and	esi, 7
	cmp	rax, 112
	jae	.LBB3_348
# %bb.234:
	xor	eax, eax
	jmp	.LBB3_350
.LBB3_256:
	mov	edx, r9d
	and	edx, -32
	lea	rax, [rdx - 32]
	mov	rdi, rax
	shr	rdi, 5
	add	rdi, 1
	mov	esi, edi
	and	esi, 7
	cmp	rax, 224
	jae	.LBB3_387
# %bb.257:
	xor	eax, eax
	jmp	.LBB3_389
.LBB3_302:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB3_522
# %bb.303:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	pxor	xmm0, xmm0
	movdqa	xmm1, xmmword ptr [rip + .LCPI3_3] # xmm1 = [1,1,1,1]
.LBB3_304:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm2, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm3, xmmword ptr [rdx + 4*rdi + 16]
	pcmpeqd	xmm2, xmm0
	pandn	xmm2, xmm1
	pcmpeqd	xmm3, xmm0
	pandn	xmm3, xmm1
	movdqu	xmmword ptr [rcx + 4*rdi], xmm2
	movdqu	xmmword ptr [rcx + 4*rdi + 16], xmm3
	movdqu	xmm2, xmmword ptr [rdx + 4*rdi + 32]
	movdqu	xmm3, xmmword ptr [rdx + 4*rdi + 48]
	pcmpeqd	xmm2, xmm0
	pandn	xmm2, xmm1
	pcmpeqd	xmm3, xmm0
	pandn	xmm3, xmm1
	movdqu	xmmword ptr [rcx + 4*rdi + 32], xmm2
	movdqu	xmmword ptr [rcx + 4*rdi + 48], xmm3
	add	rdi, 16
	add	rax, 2
	jne	.LBB3_304
	jmp	.LBB3_523
.LBB3_312:
	mov	esi, eax
	and	esi, -4
	xor	edi, edi
	xorpd	xmm2, xmm2
	movapd	xmm8, xmmword ptr [rip + .LCPI3_0] # xmm8 = [-0.0E+0,-0.0E+0]
	movapd	xmm9, xmmword ptr [rip + .LCPI3_1] # xmm9 = [1.0E+0,1.0E+0]
.LBB3_313:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm4, xmmword ptr [rdx + 8*rdi]
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	movapd	xmm0, xmm4
	cmpunordpd	xmm0, xmm2
	movapd	xmm3, xmm1
	cmpunordpd	xmm3, xmm2
	movapd	xmm7, xmm4
	andpd	xmm7, xmm8
	orpd	xmm7, xmm9
	movapd	xmm6, xmm1
	andpd	xmm6, xmm8
	orpd	xmm6, xmm9
	movapd	xmm5, xmm4
	cmpneqpd	xmm5, xmm2
	andpd	xmm5, xmm7
	movapd	xmm7, xmm1
	cmpneqpd	xmm7, xmm2
	andpd	xmm7, xmm6
	blendvpd	xmm5, xmm4, xmm0
	movapd	xmm0, xmm3
	blendvpd	xmm7, xmm1, xmm0
	movupd	xmmword ptr [rcx + 8*rdi], xmm5
	movupd	xmmword ptr [rcx + 8*rdi + 16], xmm7
	add	rdi, 4
	cmp	rsi, rdi
	jne	.LBB3_313
# %bb.314:
	cmp	rsi, rax
	je	.LBB3_662
	jmp	.LBB3_315
.LBB3_320:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r8, rax
	shr	r8, 2
	add	r8, 1
	test	rax, rax
	je	.LBB3_530
# %bb.321:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	movapd	xmm0, xmmword ptr [rip + .LCPI3_0] # xmm0 = [-0.0E+0,-0.0E+0]
.LBB3_322:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm1, xmmword ptr [rdx + 8*rdi]
	movupd	xmm2, xmmword ptr [rdx + 8*rdi + 16]
	xorpd	xmm1, xmm0
	xorpd	xmm2, xmm0
	movupd	xmmword ptr [rcx + 8*rdi], xmm1
	movupd	xmmword ptr [rcx + 8*rdi + 16], xmm2
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 32]
	movupd	xmm2, xmmword ptr [rdx + 8*rdi + 48]
	xorpd	xmm1, xmm0
	xorpd	xmm2, xmm0
	movupd	xmmword ptr [rcx + 8*rdi + 32], xmm1
	movupd	xmmword ptr [rcx + 8*rdi + 48], xmm2
	add	rdi, 8
	add	rax, 2
	jne	.LBB3_322
	jmp	.LBB3_531
.LBB3_323:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r8, rax
	shr	r8, 2
	add	r8, 1
	test	rax, rax
	je	.LBB3_540
# %bb.324:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	movapd	xmm0, xmmword ptr [rip + .LCPI3_0] # xmm0 = [-0.0E+0,-0.0E+0]
.LBB3_325:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm1, xmmword ptr [rdx + 8*rdi]
	movupd	xmm2, xmmword ptr [rdx + 8*rdi + 16]
	xorpd	xmm1, xmm0
	xorpd	xmm2, xmm0
	movupd	xmmword ptr [rcx + 8*rdi], xmm1
	movupd	xmmword ptr [rcx + 8*rdi + 16], xmm2
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 32]
	movupd	xmm2, xmmword ptr [rdx + 8*rdi + 48]
	xorpd	xmm1, xmm0
	xorpd	xmm2, xmm0
	movupd	xmmword ptr [rcx + 8*rdi + 32], xmm1
	movupd	xmmword ptr [rcx + 8*rdi + 48], xmm2
	add	rdi, 8
	add	rax, 2
	jne	.LBB3_325
	jmp	.LBB3_541
.LBB3_326:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB3_550
# %bb.327:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	pxor	xmm2, xmm2
	pcmpeqd	xmm3, xmm3
	movdqa	xmm4, xmmword ptr [rip + .LCPI3_6] # xmm4 = [1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]
.LBB3_328:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm5, xmmword ptr [rdx + rdi]
	movdqu	xmm6, xmmword ptr [rdx + rdi + 16]
	movdqa	xmm0, xmm4
	pcmpgtb	xmm0, xmm5
	pcmpeqb	xmm5, xmm2
	pxor	xmm5, xmm3
	movdqa	xmm1, xmm4
	pcmpgtb	xmm1, xmm6
	pcmpeqb	xmm6, xmm2
	pxor	xmm6, xmm3
	movdqa	xmm7, xmm4
	pblendvb	xmm7, xmm5, xmm0
	movdqa	xmm5, xmm4
	movdqa	xmm0, xmm1
	pblendvb	xmm5, xmm6, xmm0
	movdqu	xmmword ptr [rcx + rdi], xmm7
	movdqu	xmmword ptr [rcx + rdi + 16], xmm5
	movdqu	xmm5, xmmword ptr [rdx + rdi + 32]
	movdqu	xmm6, xmmword ptr [rdx + rdi + 48]
	movdqa	xmm0, xmm4
	pcmpgtb	xmm0, xmm5
	pcmpeqb	xmm5, xmm2
	pxor	xmm5, xmm3
	movdqa	xmm1, xmm4
	pcmpgtb	xmm1, xmm6
	pcmpeqb	xmm6, xmm2
	pxor	xmm6, xmm3
	movdqa	xmm7, xmm4
	pblendvb	xmm7, xmm5, xmm0
	movdqa	xmm5, xmm4
	movdqa	xmm0, xmm1
	pblendvb	xmm5, xmm6, xmm0
	movdqu	xmmword ptr [rcx + rdi + 32], xmm7
	movdqu	xmmword ptr [rcx + rdi + 48], xmm5
	add	rdi, 64
	add	rax, 2
	jne	.LBB3_328
	jmp	.LBB3_551
.LBB3_329:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB3_559
# %bb.330:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB3_331:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm0, xmmword ptr [rdx + rdi]
	movdqu	xmm1, xmmword ptr [rdx + rdi + 16]
	pxor	xmm2, xmm2
	psubb	xmm2, xmm0
	pxor	xmm0, xmm0
	psubb	xmm0, xmm1
	movdqu	xmmword ptr [rcx + rdi], xmm2
	movdqu	xmmword ptr [rcx + rdi + 16], xmm0
	movdqu	xmm0, xmmword ptr [rdx + rdi + 32]
	movdqu	xmm1, xmmword ptr [rdx + rdi + 48]
	pxor	xmm2, xmm2
	psubb	xmm2, xmm0
	pxor	xmm0, xmm0
	psubb	xmm0, xmm1
	movdqu	xmmword ptr [rcx + rdi + 32], xmm2
	movdqu	xmmword ptr [rcx + rdi + 48], xmm0
	add	rdi, 64
	add	rax, 2
	jne	.LBB3_331
	jmp	.LBB3_560
.LBB3_332:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r8, rax
	shr	r8, 2
	add	r8, 1
	test	rax, rax
	je	.LBB3_567
# %bb.333:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	pxor	xmm0, xmm0
	movdqa	xmm1, xmmword ptr [rip + .LCPI3_4] # xmm1 = [1,1]
.LBB3_334:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm2, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm3, xmmword ptr [rdx + 8*rdi + 16]
	pcmpeqq	xmm2, xmm0
	pandn	xmm2, xmm1
	pcmpeqq	xmm3, xmm0
	pandn	xmm3, xmm1
	movdqu	xmmword ptr [rcx + 8*rdi], xmm2
	movdqu	xmmword ptr [rcx + 8*rdi + 16], xmm3
	movdqu	xmm2, xmmword ptr [rdx + 8*rdi + 32]
	movdqu	xmm3, xmmword ptr [rdx + 8*rdi + 48]
	pcmpeqq	xmm2, xmm0
	pandn	xmm2, xmm1
	pcmpeqq	xmm3, xmm0
	pandn	xmm3, xmm1
	movdqu	xmmword ptr [rcx + 8*rdi + 32], xmm2
	movdqu	xmmword ptr [rcx + 8*rdi + 48], xmm3
	add	rdi, 8
	add	rax, 2
	jne	.LBB3_334
	jmp	.LBB3_568
.LBB3_342:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB3_575
# %bb.343:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	pxor	xmm0, xmm0
	movdqa	xmm1, xmmword ptr [rip + .LCPI3_5] # xmm1 = [1,1,1,1,1,1,1,1]
.LBB3_344:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm2, xmmword ptr [rdx + 2*rdi]
	movdqu	xmm3, xmmword ptr [rdx + 2*rdi + 16]
	pcmpeqw	xmm2, xmm0
	pandn	xmm2, xmm1
	pcmpeqw	xmm3, xmm0
	pandn	xmm3, xmm1
	movdqu	xmmword ptr [rcx + 2*rdi], xmm2
	movdqu	xmmword ptr [rcx + 2*rdi + 16], xmm3
	movdqu	xmm2, xmmword ptr [rdx + 2*rdi + 32]
	movdqu	xmm3, xmmword ptr [rdx + 2*rdi + 48]
	pcmpeqw	xmm2, xmm0
	pandn	xmm2, xmm1
	pcmpeqw	xmm3, xmm0
	pandn	xmm3, xmm1
	movdqu	xmmword ptr [rcx + 2*rdi + 32], xmm2
	movdqu	xmmword ptr [rcx + 2*rdi + 48], xmm3
	add	rdi, 32
	add	rax, 2
	jne	.LBB3_344
	jmp	.LBB3_576
.LBB3_345:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB3_583
# %bb.346:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	pxor	xmm2, xmm2
	pcmpeqd	xmm3, xmm3
	movdqa	xmm4, xmmword ptr [rip + .LCPI3_5] # xmm4 = [1,1,1,1,1,1,1,1]
.LBB3_347:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm5, xmmword ptr [rdx + 2*rdi]
	movdqu	xmm6, xmmword ptr [rdx + 2*rdi + 16]
	movdqa	xmm0, xmm4
	pcmpgtw	xmm0, xmm5
	pcmpeqw	xmm5, xmm2
	pxor	xmm5, xmm3
	movdqa	xmm1, xmm4
	pcmpgtw	xmm1, xmm6
	pcmpeqw	xmm6, xmm2
	pxor	xmm6, xmm3
	movdqa	xmm7, xmm4
	pblendvb	xmm7, xmm5, xmm0
	movdqa	xmm5, xmm4
	movdqa	xmm0, xmm1
	pblendvb	xmm5, xmm6, xmm0
	movdqu	xmmword ptr [rcx + 2*rdi], xmm7
	movdqu	xmmword ptr [rcx + 2*rdi + 16], xmm5
	movdqu	xmm5, xmmword ptr [rdx + 2*rdi + 32]
	movdqu	xmm6, xmmword ptr [rdx + 2*rdi + 48]
	movdqa	xmm0, xmm4
	pcmpgtw	xmm0, xmm5
	pcmpeqw	xmm5, xmm2
	pxor	xmm5, xmm3
	movdqa	xmm1, xmm4
	pcmpgtw	xmm1, xmm6
	pcmpeqw	xmm6, xmm2
	pxor	xmm6, xmm3
	movdqa	xmm7, xmm4
	pblendvb	xmm7, xmm5, xmm0
	movdqa	xmm5, xmm4
	movdqa	xmm0, xmm1
	pblendvb	xmm5, xmm6, xmm0
	movdqu	xmmword ptr [rcx + 2*rdi + 32], xmm7
	movdqu	xmmword ptr [rcx + 2*rdi + 48], xmm5
	add	rdi, 32
	add	rax, 2
	jne	.LBB3_347
	jmp	.LBB3_584
.LBB3_355:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB3_592
# %bb.356:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB3_357:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm0, xmmword ptr [rdx + 2*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi + 16]
	pxor	xmm2, xmm2
	psubw	xmm2, xmm0
	pxor	xmm0, xmm0
	psubw	xmm0, xmm1
	movdqu	xmmword ptr [rcx + 2*rdi], xmm2
	movdqu	xmmword ptr [rcx + 2*rdi + 16], xmm0
	movdqu	xmm0, xmmword ptr [rdx + 2*rdi + 32]
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi + 48]
	pxor	xmm2, xmm2
	psubw	xmm2, xmm0
	pxor	xmm0, xmm0
	psubw	xmm0, xmm1
	movdqu	xmmword ptr [rcx + 2*rdi + 32], xmm2
	movdqu	xmmword ptr [rcx + 2*rdi + 48], xmm0
	add	rdi, 32
	add	rax, 2
	jne	.LBB3_357
	jmp	.LBB3_593
.LBB3_358:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r8, rax
	shr	r8, 2
	add	r8, 1
	test	rax, rax
	je	.LBB3_600
# %bb.359:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	pxor	xmm2, xmm2
	pcmpeqd	xmm3, xmm3
	movdqa	xmm4, xmmword ptr [rip + .LCPI3_4] # xmm4 = [1,1]
.LBB3_360:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm5, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm6, xmmword ptr [rdx + 8*rdi + 16]
	movdqa	xmm0, xmm4
	pcmpgtq	xmm0, xmm5
	pcmpeqq	xmm5, xmm2
	pxor	xmm5, xmm3
	movdqa	xmm1, xmm4
	pcmpgtq	xmm1, xmm6
	pcmpeqq	xmm6, xmm2
	pxor	xmm6, xmm3
	movdqa	xmm7, xmm4
	blendvpd	xmm7, xmm5, xmm0
	movdqa	xmm5, xmm4
	movdqa	xmm0, xmm1
	blendvpd	xmm5, xmm6, xmm0
	movupd	xmmword ptr [rcx + 8*rdi], xmm7
	movupd	xmmword ptr [rcx + 8*rdi + 16], xmm5
	movdqu	xmm5, xmmword ptr [rdx + 8*rdi + 32]
	movdqu	xmm6, xmmword ptr [rdx + 8*rdi + 48]
	movdqa	xmm0, xmm4
	pcmpgtq	xmm0, xmm5
	pcmpeqq	xmm5, xmm2
	pxor	xmm5, xmm3
	movdqa	xmm1, xmm4
	pcmpgtq	xmm1, xmm6
	pcmpeqq	xmm6, xmm2
	pxor	xmm6, xmm3
	movdqa	xmm7, xmm4
	blendvpd	xmm7, xmm5, xmm0
	movdqa	xmm5, xmm4
	movdqa	xmm0, xmm1
	blendvpd	xmm5, xmm6, xmm0
	movupd	xmmword ptr [rcx + 8*rdi + 32], xmm7
	movupd	xmmword ptr [rcx + 8*rdi + 48], xmm5
	add	rdi, 8
	add	rax, 2
	jne	.LBB3_360
	jmp	.LBB3_601
.LBB3_361:
	mov	esi, eax
	and	esi, -8
	xor	edi, edi
	xorps	xmm2, xmm2
	movdqa	xmm8, xmmword ptr [rip + .LCPI3_3] # xmm8 = [1,1,1,1]
.LBB3_362:                              # =>This Inner Loop Header: Depth=1
	movups	xmm3, xmmword ptr [rdx + 4*rdi]
	movups	xmm5, xmmword ptr [rdx + 4*rdi + 16]
	movaps	xmm0, xmm3
	cmpordps	xmm0, xmm2
	movaps	xmm1, xmm5
	cmpordps	xmm1, xmm2
	movaps	xmm6, xmm3
	psrad	xmm6, 31
	por	xmm6, xmm8
	movaps	xmm7, xmm5
	psrad	xmm7, 31
	por	xmm7, xmm8
	cvtdq2ps	xmm6, xmm6
	cvtdq2ps	xmm7, xmm7
	movaps	xmm4, xmm3
	cmpneqps	xmm4, xmm2
	andps	xmm4, xmm6
	movaps	xmm6, xmm5
	cmpneqps	xmm6, xmm2
	andps	xmm6, xmm7
	blendvps	xmm3, xmm4, xmm0
	movaps	xmm0, xmm1
	blendvps	xmm5, xmm6, xmm0
	movups	xmmword ptr [rcx + 4*rdi], xmm3
	movups	xmmword ptr [rcx + 4*rdi + 16], xmm5
	add	rdi, 8
	cmp	rsi, rdi
	jne	.LBB3_362
# %bb.363:
	cmp	rsi, rax
	je	.LBB3_662
	jmp	.LBB3_364
.LBB3_375:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r8, rax
	shr	r8, 2
	add	r8, 1
	test	rax, rax
	je	.LBB3_609
# %bb.376:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB3_377:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	pxor	xmm2, xmm2
	psubq	xmm2, xmm0
	pxor	xmm0, xmm0
	psubq	xmm0, xmm1
	movdqu	xmmword ptr [rcx + 8*rdi], xmm2
	movdqu	xmmword ptr [rcx + 8*rdi + 16], xmm0
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi + 32]
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 48]
	pxor	xmm2, xmm2
	psubq	xmm2, xmm0
	pxor	xmm0, xmm0
	psubq	xmm0, xmm1
	movdqu	xmmword ptr [rcx + 8*rdi + 32], xmm2
	movdqu	xmmword ptr [rcx + 8*rdi + 48], xmm0
	add	rdi, 8
	add	rax, 2
	jne	.LBB3_377
	jmp	.LBB3_610
.LBB3_378:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB3_617
# %bb.379:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	movapd	xmm0, xmmword ptr [rip + .LCPI3_7] # xmm0 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
.LBB3_380:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm1, xmmword ptr [rdx + 4*rdi]
	movupd	xmm2, xmmword ptr [rdx + 4*rdi + 16]
	xorpd	xmm1, xmm0
	xorpd	xmm2, xmm0
	movupd	xmmword ptr [rcx + 4*rdi], xmm1
	movupd	xmmword ptr [rcx + 4*rdi + 16], xmm2
	movupd	xmm1, xmmword ptr [rdx + 4*rdi + 32]
	movupd	xmm2, xmmword ptr [rdx + 4*rdi + 48]
	xorpd	xmm1, xmm0
	xorpd	xmm2, xmm0
	movupd	xmmword ptr [rcx + 4*rdi + 32], xmm1
	movupd	xmmword ptr [rcx + 4*rdi + 48], xmm2
	add	rdi, 16
	add	rax, 2
	jne	.LBB3_380
	jmp	.LBB3_618
.LBB3_381:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB3_627
# %bb.382:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	movapd	xmm0, xmmword ptr [rip + .LCPI3_7] # xmm0 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
.LBB3_383:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm1, xmmword ptr [rdx + 4*rdi]
	movupd	xmm2, xmmword ptr [rdx + 4*rdi + 16]
	xorpd	xmm1, xmm0
	xorpd	xmm2, xmm0
	movupd	xmmword ptr [rcx + 4*rdi], xmm1
	movupd	xmmword ptr [rcx + 4*rdi + 16], xmm2
	movupd	xmm1, xmmword ptr [rdx + 4*rdi + 32]
	movupd	xmm2, xmmword ptr [rdx + 4*rdi + 48]
	xorpd	xmm1, xmm0
	xorpd	xmm2, xmm0
	movupd	xmmword ptr [rcx + 4*rdi + 32], xmm1
	movupd	xmmword ptr [rcx + 4*rdi + 48], xmm2
	add	rdi, 16
	add	rax, 2
	jne	.LBB3_383
	jmp	.LBB3_628
.LBB3_384:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB3_637
# %bb.385:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	pxor	xmm0, xmm0
	movdqa	xmm1, xmmword ptr [rip + .LCPI3_6] # xmm1 = [1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]
.LBB3_386:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm2, xmmword ptr [rdx + rdi]
	movdqu	xmm3, xmmword ptr [rdx + rdi + 16]
	pcmpeqb	xmm2, xmm0
	pandn	xmm2, xmm1
	pcmpeqb	xmm3, xmm0
	pandn	xmm3, xmm1
	movdqu	xmmword ptr [rcx + rdi], xmm2
	movdqu	xmmword ptr [rcx + rdi + 16], xmm3
	movdqu	xmm2, xmmword ptr [rdx + rdi + 32]
	movdqu	xmm3, xmmword ptr [rdx + rdi + 48]
	pcmpeqb	xmm2, xmm0
	pandn	xmm2, xmm1
	pcmpeqb	xmm3, xmm0
	pandn	xmm3, xmm1
	movdqu	xmmword ptr [rcx + rdi + 32], xmm2
	movdqu	xmmword ptr [rcx + rdi + 48], xmm3
	add	rdi, 64
	add	rax, 2
	jne	.LBB3_386
	jmp	.LBB3_638
.LBB3_394:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB3_645
# %bb.395:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	pxor	xmm2, xmm2
	pcmpeqd	xmm3, xmm3
	movdqa	xmm4, xmmword ptr [rip + .LCPI3_3] # xmm4 = [1,1,1,1]
.LBB3_396:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm5, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm6, xmmword ptr [rdx + 4*rdi + 16]
	movdqa	xmm0, xmm4
	pcmpgtd	xmm0, xmm5
	pcmpeqd	xmm5, xmm2
	pxor	xmm5, xmm3
	movdqa	xmm1, xmm4
	pcmpgtd	xmm1, xmm6
	pcmpeqd	xmm6, xmm2
	pxor	xmm6, xmm3
	movdqa	xmm7, xmm4
	blendvps	xmm7, xmm5, xmm0
	movdqa	xmm5, xmm4
	movdqa	xmm0, xmm1
	blendvps	xmm5, xmm6, xmm0
	movups	xmmword ptr [rcx + 4*rdi], xmm7
	movups	xmmword ptr [rcx + 4*rdi + 16], xmm5
	movdqu	xmm5, xmmword ptr [rdx + 4*rdi + 32]
	movdqu	xmm6, xmmword ptr [rdx + 4*rdi + 48]
	movdqa	xmm0, xmm4
	pcmpgtd	xmm0, xmm5
	pcmpeqd	xmm5, xmm2
	pxor	xmm5, xmm3
	movdqa	xmm1, xmm4
	pcmpgtd	xmm1, xmm6
	pcmpeqd	xmm6, xmm2
	pxor	xmm6, xmm3
	movdqa	xmm7, xmm4
	blendvps	xmm7, xmm5, xmm0
	movdqa	xmm5, xmm4
	movdqa	xmm0, xmm1
	blendvps	xmm5, xmm6, xmm0
	movups	xmmword ptr [rcx + 4*rdi + 32], xmm7
	movups	xmmword ptr [rcx + 4*rdi + 48], xmm5
	add	rdi, 16
	add	rax, 2
	jne	.LBB3_396
	jmp	.LBB3_646
.LBB3_397:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB3_654
# %bb.398:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB3_399:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm0, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	pxor	xmm2, xmm2
	psubd	xmm2, xmm0
	pxor	xmm0, xmm0
	psubd	xmm0, xmm1
	movdqu	xmmword ptr [rcx + 4*rdi], xmm2
	movdqu	xmmword ptr [rcx + 4*rdi + 16], xmm0
	movdqu	xmm0, xmmword ptr [rdx + 4*rdi + 32]
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 48]
	pxor	xmm2, xmm2
	psubd	xmm2, xmm0
	pxor	xmm0, xmm0
	psubd	xmm0, xmm1
	movdqu	xmmword ptr [rcx + 4*rdi + 32], xmm2
	movdqu	xmmword ptr [rcx + 4*rdi + 48], xmm0
	add	rdi, 16
	add	rax, 2
	jne	.LBB3_399
	jmp	.LBB3_655
.LBB3_400:
	and	rdi, -4
	neg	rdi
	xor	eax, eax
.LBB3_401:                              # =>This Inner Loop Header: Depth=1
	movups	xmm0, xmmword ptr [rdx + 4*rax]
	movups	xmm1, xmmword ptr [rdx + 4*rax + 16]
	movups	xmmword ptr [rcx + 4*rax], xmm0
	movups	xmmword ptr [rcx + 4*rax + 16], xmm1
	movups	xmm0, xmmword ptr [rdx + 4*rax + 32]
	movups	xmm1, xmmword ptr [rdx + 4*rax + 48]
	movups	xmmword ptr [rcx + 4*rax + 32], xmm0
	movups	xmmword ptr [rcx + 4*rax + 48], xmm1
	movups	xmm0, xmmword ptr [rdx + 4*rax + 64]
	movups	xmm1, xmmword ptr [rdx + 4*rax + 80]
	movups	xmmword ptr [rcx + 4*rax + 64], xmm0
	movups	xmmword ptr [rcx + 4*rax + 80], xmm1
	movupd	xmm0, xmmword ptr [rdx + 4*rax + 96]
	movupd	xmm1, xmmword ptr [rdx + 4*rax + 112]
	movupd	xmmword ptr [rcx + 4*rax + 96], xmm0
	movupd	xmmword ptr [rcx + 4*rax + 112], xmm1
	add	rax, 32
	add	rdi, 4
	jne	.LBB3_401
.LBB3_402:
	test	r8, r8
	je	.LBB3_405
# %bb.403:
	lea	rax, [4*rax + 16]
	neg	r8
.LBB3_404:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm0, xmmword ptr [rdx + rax - 16]
	movupd	xmm1, xmmword ptr [rdx + rax]
	movupd	xmmword ptr [rcx + rax - 16], xmm0
	movupd	xmmword ptr [rcx + rax], xmm1
	add	rax, 32
	inc	r8
	jne	.LBB3_404
.LBB3_405:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_406
.LBB3_305:
	and	rdi, -8
	neg	rdi
	xor	eax, eax
	xorpd	xmm0, xmm0
.LBB3_306:                              # =>This Inner Loop Header: Depth=1
	movupd	xmmword ptr [rcx + 4*rax], xmm0
	movupd	xmmword ptr [rcx + 4*rax + 16], xmm0
	movupd	xmmword ptr [rcx + 4*rax + 32], xmm0
	movupd	xmmword ptr [rcx + 4*rax + 48], xmm0
	movupd	xmmword ptr [rcx + 4*rax + 64], xmm0
	movupd	xmmword ptr [rcx + 4*rax + 80], xmm0
	movupd	xmmword ptr [rcx + 4*rax + 96], xmm0
	movupd	xmmword ptr [rcx + 4*rax + 112], xmm0
	movupd	xmmword ptr [rcx + 4*rax + 128], xmm0
	movupd	xmmword ptr [rcx + 4*rax + 144], xmm0
	movupd	xmmword ptr [rcx + 4*rax + 160], xmm0
	movupd	xmmword ptr [rcx + 4*rax + 176], xmm0
	movupd	xmmword ptr [rcx + 4*rax + 192], xmm0
	movupd	xmmword ptr [rcx + 4*rax + 208], xmm0
	movupd	xmmword ptr [rcx + 4*rax + 224], xmm0
	movupd	xmmword ptr [rcx + 4*rax + 240], xmm0
	add	rax, 64
	add	rdi, 8
	jne	.LBB3_306
.LBB3_307:
	test	rsi, rsi
	je	.LBB3_310
# %bb.308:
	lea	rax, [rcx + 4*rax]
	add	rax, 16
	neg	rsi
	xorpd	xmm0, xmm0
.LBB3_309:                              # =>This Inner Loop Header: Depth=1
	movupd	xmmword ptr [rax - 16], xmm0
	movupd	xmmword ptr [rax], xmm0
	add	rax, 32
	inc	rsi
	jne	.LBB3_309
.LBB3_310:
	cmp	rdx, r9
	je	.LBB3_662
	.p2align	4, 0x90
.LBB3_311:                              # =>This Inner Loop Header: Depth=1
	mov	dword ptr [rcx + 4*rdx], 0
	add	rdx, 1
	cmp	r9, rdx
	jne	.LBB3_311
	jmp	.LBB3_662
.LBB3_410:
	and	rdi, -4
	neg	rdi
	xor	eax, eax
.LBB3_411:                              # =>This Inner Loop Header: Depth=1
	movups	xmm0, xmmword ptr [rdx + 8*rax]
	movups	xmm1, xmmword ptr [rdx + 8*rax + 16]
	movups	xmmword ptr [rcx + 8*rax], xmm0
	movups	xmmword ptr [rcx + 8*rax + 16], xmm1
	movups	xmm0, xmmword ptr [rdx + 8*rax + 32]
	movups	xmm1, xmmword ptr [rdx + 8*rax + 48]
	movups	xmmword ptr [rcx + 8*rax + 32], xmm0
	movups	xmmword ptr [rcx + 8*rax + 48], xmm1
	movups	xmm0, xmmword ptr [rdx + 8*rax + 64]
	movups	xmm1, xmmword ptr [rdx + 8*rax + 80]
	movups	xmmword ptr [rcx + 8*rax + 64], xmm0
	movups	xmmword ptr [rcx + 8*rax + 80], xmm1
	movupd	xmm0, xmmword ptr [rdx + 8*rax + 96]
	movupd	xmm1, xmmword ptr [rdx + 8*rax + 112]
	movupd	xmmword ptr [rcx + 8*rax + 96], xmm0
	movupd	xmmword ptr [rcx + 8*rax + 112], xmm1
	add	rax, 16
	add	rdi, 4
	jne	.LBB3_411
.LBB3_412:
	test	r8, r8
	je	.LBB3_415
# %bb.413:
	lea	rax, [8*rax + 16]
	neg	r8
.LBB3_414:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm0, xmmword ptr [rdx + rax - 16]
	movupd	xmm1, xmmword ptr [rdx + rax]
	movupd	xmmword ptr [rcx + rax - 16], xmm0
	movupd	xmmword ptr [rcx + rax], xmm1
	add	rax, 32
	inc	r8
	jne	.LBB3_414
.LBB3_415:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_416
.LBB3_335:
	and	rdi, -8
	neg	rdi
	xor	eax, eax
	xorpd	xmm0, xmm0
.LBB3_336:                              # =>This Inner Loop Header: Depth=1
	movupd	xmmword ptr [rcx + 8*rax], xmm0
	movupd	xmmword ptr [rcx + 8*rax + 16], xmm0
	movupd	xmmword ptr [rcx + 8*rax + 32], xmm0
	movupd	xmmword ptr [rcx + 8*rax + 48], xmm0
	movupd	xmmword ptr [rcx + 8*rax + 64], xmm0
	movupd	xmmword ptr [rcx + 8*rax + 80], xmm0
	movupd	xmmword ptr [rcx + 8*rax + 96], xmm0
	movupd	xmmword ptr [rcx + 8*rax + 112], xmm0
	movupd	xmmword ptr [rcx + 8*rax + 128], xmm0
	movupd	xmmword ptr [rcx + 8*rax + 144], xmm0
	movupd	xmmword ptr [rcx + 8*rax + 160], xmm0
	movupd	xmmword ptr [rcx + 8*rax + 176], xmm0
	movupd	xmmword ptr [rcx + 8*rax + 192], xmm0
	movupd	xmmword ptr [rcx + 8*rax + 208], xmm0
	movupd	xmmword ptr [rcx + 8*rax + 224], xmm0
	movupd	xmmword ptr [rcx + 8*rax + 240], xmm0
	add	rax, 32
	add	rdi, 8
	jne	.LBB3_336
.LBB3_337:
	test	rsi, rsi
	je	.LBB3_340
# %bb.338:
	lea	rax, [rcx + 8*rax]
	add	rax, 16
	neg	rsi
	xorpd	xmm0, xmm0
.LBB3_339:                              # =>This Inner Loop Header: Depth=1
	movupd	xmmword ptr [rax - 16], xmm0
	movupd	xmmword ptr [rax], xmm0
	add	rax, 32
	inc	rsi
	jne	.LBB3_339
.LBB3_340:
	cmp	rdx, r9
	je	.LBB3_662
	.p2align	4, 0x90
.LBB3_341:                              # =>This Inner Loop Header: Depth=1
	mov	qword ptr [rcx + 8*rdx], 0
	add	rdx, 1
	cmp	r9, rdx
	jne	.LBB3_341
	jmp	.LBB3_662
.LBB3_420:
	and	rdi, -4
	neg	rdi
	xor	eax, eax
.LBB3_421:                              # =>This Inner Loop Header: Depth=1
	movups	xmm0, xmmword ptr [rdx + 2*rax]
	movups	xmm1, xmmword ptr [rdx + 2*rax + 16]
	movups	xmmword ptr [rcx + 2*rax], xmm0
	movups	xmmword ptr [rcx + 2*rax + 16], xmm1
	movups	xmm0, xmmword ptr [rdx + 2*rax + 32]
	movups	xmm1, xmmword ptr [rdx + 2*rax + 48]
	movups	xmmword ptr [rcx + 2*rax + 32], xmm0
	movups	xmmword ptr [rcx + 2*rax + 48], xmm1
	movups	xmm0, xmmword ptr [rdx + 2*rax + 64]
	movups	xmm1, xmmword ptr [rdx + 2*rax + 80]
	movups	xmmword ptr [rcx + 2*rax + 64], xmm0
	movups	xmmword ptr [rcx + 2*rax + 80], xmm1
	movupd	xmm0, xmmword ptr [rdx + 2*rax + 96]
	movupd	xmm1, xmmword ptr [rdx + 2*rax + 112]
	movupd	xmmword ptr [rcx + 2*rax + 96], xmm0
	movupd	xmmword ptr [rcx + 2*rax + 112], xmm1
	add	rax, 64
	add	rdi, 4
	jne	.LBB3_421
.LBB3_422:
	test	r8, r8
	je	.LBB3_425
# %bb.423:
	add	rax, rax
	add	rax, 16
	neg	r8
.LBB3_424:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm0, xmmword ptr [rdx + rax - 16]
	movupd	xmm1, xmmword ptr [rdx + rax]
	movupd	xmmword ptr [rcx + rax - 16], xmm0
	movupd	xmmword ptr [rcx + rax], xmm1
	add	rax, 32
	inc	r8
	jne	.LBB3_424
.LBB3_425:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_426
.LBB3_430:
	and	rdi, -4
	neg	rdi
	xor	eax, eax
.LBB3_431:                              # =>This Inner Loop Header: Depth=1
	movups	xmm0, xmmword ptr [rdx + rax]
	movups	xmm1, xmmword ptr [rdx + rax + 16]
	movups	xmmword ptr [rcx + rax], xmm0
	movups	xmmword ptr [rcx + rax + 16], xmm1
	movups	xmm0, xmmword ptr [rdx + rax + 32]
	movups	xmm1, xmmword ptr [rdx + rax + 48]
	movups	xmmword ptr [rcx + rax + 32], xmm0
	movups	xmmword ptr [rcx + rax + 48], xmm1
	movups	xmm0, xmmword ptr [rdx + rax + 64]
	movups	xmm1, xmmword ptr [rdx + rax + 80]
	movups	xmmword ptr [rcx + rax + 64], xmm0
	movups	xmmword ptr [rcx + rax + 80], xmm1
	movupd	xmm0, xmmword ptr [rdx + rax + 96]
	movupd	xmm1, xmmword ptr [rdx + rax + 112]
	movupd	xmmword ptr [rcx + rax + 96], xmm0
	movupd	xmmword ptr [rcx + rax + 112], xmm1
	sub	rax, -128
	add	rdi, 4
	jne	.LBB3_431
.LBB3_432:
	test	r8, r8
	je	.LBB3_435
# %bb.433:
	add	rax, 16
	neg	r8
.LBB3_434:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm0, xmmword ptr [rdx + rax - 16]
	movupd	xmm1, xmmword ptr [rdx + rax]
	movupd	xmmword ptr [rcx + rax - 16], xmm0
	movupd	xmmword ptr [rcx + rax], xmm1
	add	rax, 32
	inc	r8
	jne	.LBB3_434
.LBB3_435:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_436
.LBB3_348:
	and	rdi, -8
	neg	rdi
	xor	eax, eax
	xorpd	xmm0, xmm0
.LBB3_349:                              # =>This Inner Loop Header: Depth=1
	movupd	xmmword ptr [rcx + 2*rax], xmm0
	movupd	xmmword ptr [rcx + 2*rax + 16], xmm0
	movupd	xmmword ptr [rcx + 2*rax + 32], xmm0
	movupd	xmmword ptr [rcx + 2*rax + 48], xmm0
	movupd	xmmword ptr [rcx + 2*rax + 64], xmm0
	movupd	xmmword ptr [rcx + 2*rax + 80], xmm0
	movupd	xmmword ptr [rcx + 2*rax + 96], xmm0
	movupd	xmmword ptr [rcx + 2*rax + 112], xmm0
	movupd	xmmword ptr [rcx + 2*rax + 128], xmm0
	movupd	xmmword ptr [rcx + 2*rax + 144], xmm0
	movupd	xmmword ptr [rcx + 2*rax + 160], xmm0
	movupd	xmmword ptr [rcx + 2*rax + 176], xmm0
	movupd	xmmword ptr [rcx + 2*rax + 192], xmm0
	movupd	xmmword ptr [rcx + 2*rax + 208], xmm0
	movupd	xmmword ptr [rcx + 2*rax + 224], xmm0
	movupd	xmmword ptr [rcx + 2*rax + 240], xmm0
	sub	rax, -128
	add	rdi, 8
	jne	.LBB3_349
.LBB3_350:
	test	rsi, rsi
	je	.LBB3_353
# %bb.351:
	lea	rax, [rcx + 2*rax]
	add	rax, 16
	neg	rsi
	xorpd	xmm0, xmm0
.LBB3_352:                              # =>This Inner Loop Header: Depth=1
	movupd	xmmword ptr [rax - 16], xmm0
	movupd	xmmword ptr [rax], xmm0
	add	rax, 32
	inc	rsi
	jne	.LBB3_352
.LBB3_353:
	cmp	rdx, r9
	je	.LBB3_662
	.p2align	4, 0x90
.LBB3_354:                              # =>This Inner Loop Header: Depth=1
	mov	word ptr [rcx + 2*rdx], 0
	add	rdx, 1
	cmp	r9, rdx
	jne	.LBB3_354
	jmp	.LBB3_662
.LBB3_387:
	and	rdi, -8
	neg	rdi
	xor	eax, eax
	xorpd	xmm0, xmm0
.LBB3_388:                              # =>This Inner Loop Header: Depth=1
	movupd	xmmword ptr [rcx + rax], xmm0
	movupd	xmmword ptr [rcx + rax + 16], xmm0
	movupd	xmmword ptr [rcx + rax + 32], xmm0
	movupd	xmmword ptr [rcx + rax + 48], xmm0
	movupd	xmmword ptr [rcx + rax + 64], xmm0
	movupd	xmmword ptr [rcx + rax + 80], xmm0
	movupd	xmmword ptr [rcx + rax + 96], xmm0
	movupd	xmmword ptr [rcx + rax + 112], xmm0
	movupd	xmmword ptr [rcx + rax + 128], xmm0
	movupd	xmmword ptr [rcx + rax + 144], xmm0
	movupd	xmmword ptr [rcx + rax + 160], xmm0
	movupd	xmmword ptr [rcx + rax + 176], xmm0
	movupd	xmmword ptr [rcx + rax + 192], xmm0
	movupd	xmmword ptr [rcx + rax + 208], xmm0
	movupd	xmmword ptr [rcx + rax + 224], xmm0
	movupd	xmmword ptr [rcx + rax + 240], xmm0
	add	rax, 256
	add	rdi, 8
	jne	.LBB3_388
.LBB3_389:
	test	rsi, rsi
	je	.LBB3_392
# %bb.390:
	add	rax, rcx
	add	rax, 16
	neg	rsi
	xorpd	xmm0, xmm0
.LBB3_391:                              # =>This Inner Loop Header: Depth=1
	movupd	xmmword ptr [rax - 16], xmm0
	movupd	xmmword ptr [rax], xmm0
	add	rax, 32
	inc	rsi
	jne	.LBB3_391
.LBB3_392:
	cmp	rdx, r9
	je	.LBB3_662
	.p2align	4, 0x90
.LBB3_393:                              # =>This Inner Loop Header: Depth=1
	mov	byte ptr [rcx + rdx], 0
	add	rdx, 1
	cmp	r9, rdx
	jne	.LBB3_393
	jmp	.LBB3_662
.LBB3_440:
	xor	edi, edi
.LBB3_441:
	test	r8b, 1
	je	.LBB3_443
# %bb.442:
	movupd	xmm0, xmmword ptr [rdx + 8*rdi]
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	movapd	xmm2, xmmword ptr [rip + .LCPI3_8] # xmm2 = [9223372036854775807,9223372036854775807]
	andpd	xmm0, xmm2
	andpd	xmm1, xmm2
	movupd	xmmword ptr [rcx + 8*rdi], xmm0
	movupd	xmmword ptr [rcx + 8*rdi + 16], xmm1
.LBB3_443:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_444
.LBB3_448:
	xor	edi, edi
.LBB3_449:
	test	r8b, 1
	je	.LBB3_451
# %bb.450:
	pmovsxbd	xmm3, dword ptr [rdx + rdi + 12]
	pmovsxbd	xmm0, dword ptr [rdx + rdi + 8]
	pmovsxbd	xmm2, dword ptr [rdx + rdi + 4]
	pmovsxbd	xmm1, dword ptr [rdx + rdi]
	movdqa	xmm4, xmm1
	psrad	xmm4, 7
	movdqa	xmm5, xmm2
	psrad	xmm5, 7
	movdqa	xmm6, xmm0
	psrad	xmm6, 7
	movdqa	xmm7, xmm3
	psrad	xmm7, 7
	paddd	xmm3, xmm7
	paddd	xmm0, xmm6
	paddd	xmm2, xmm5
	paddd	xmm1, xmm4
	pxor	xmm1, xmm4
	pxor	xmm2, xmm5
	pxor	xmm0, xmm6
	pxor	xmm3, xmm7
	movdqa	xmm4, xmmword ptr [rip + .LCPI3_10] # xmm4 = [255,0,0,0,255,0,0,0,255,0,0,0,255,0,0,0]
	pand	xmm3, xmm4
	pand	xmm0, xmm4
	packusdw	xmm0, xmm3
	pand	xmm2, xmm4
	pand	xmm1, xmm4
	packusdw	xmm1, xmm2
	packuswb	xmm1, xmm0
	movdqu	xmmword ptr [rcx + rdi], xmm1
.LBB3_451:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_452
.LBB3_456:
	xor	edi, edi
.LBB3_457:
	test	r8b, 1
	je	.LBB3_459
# %bb.458:
	movdqu	xmm0, xmmword ptr [rdx + 2*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi + 16]
	pxor	xmm2, xmm2
	pxor	xmm3, xmm3
	psubw	xmm3, xmm0
	psubw	xmm2, xmm1
	movdqu	xmmword ptr [rcx + 2*rdi], xmm3
	movdqu	xmmword ptr [rcx + 2*rdi + 16], xmm2
.LBB3_459:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_460
.LBB3_464:
	xor	edi, edi
.LBB3_465:
	test	r8b, 1
	je	.LBB3_467
# %bb.466:
	pmovsxwd	xmm0, qword ptr [rdx + 2*rdi + 8]
	pmovsxwd	xmm1, qword ptr [rdx + 2*rdi]
	movdqa	xmm2, xmm1
	psrad	xmm2, 15
	movdqa	xmm3, xmm0
	psrad	xmm3, 15
	paddd	xmm0, xmm3
	paddd	xmm1, xmm2
	pxor	xmm1, xmm2
	pxor	xmm0, xmm3
	pxor	xmm2, xmm2
	pblendw	xmm0, xmm2, 170                 # xmm0 = xmm0[0],xmm2[1],xmm0[2],xmm2[3],xmm0[4],xmm2[5],xmm0[6],xmm2[7]
	pblendw	xmm1, xmm2, 170                 # xmm1 = xmm1[0],xmm2[1],xmm1[2],xmm2[3],xmm1[4],xmm2[5],xmm1[6],xmm2[7]
	packusdw	xmm1, xmm0
	movdqu	xmmword ptr [rcx + 2*rdi], xmm1
.LBB3_467:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_468
.LBB3_472:
	xor	edi, edi
.LBB3_473:
	test	r8b, 1
	je	.LBB3_475
# %bb.474:
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 8*rdi + 16]
	pxor	xmm3, xmm3
	pxor	xmm4, xmm4
	psubq	xmm4, xmm1
	movdqa	xmm0, xmm1
	blendvpd	xmm1, xmm4, xmm0
	psubq	xmm3, xmm2
	movdqa	xmm0, xmm2
	blendvpd	xmm2, xmm3, xmm0
	movupd	xmmword ptr [rcx + 8*rdi], xmm1
	movupd	xmmword ptr [rcx + 8*rdi + 16], xmm2
.LBB3_475:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_476
.LBB3_480:
	xor	edi, edi
.LBB3_481:
	test	r8b, 1
	je	.LBB3_483
# %bb.482:
	movupd	xmm0, xmmword ptr [rdx + 4*rdi]
	movupd	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	movapd	xmm2, xmmword ptr [rip + .LCPI3_9] # xmm2 = [2147483647,2147483647,2147483647,2147483647]
	andpd	xmm0, xmm2
	andpd	xmm1, xmm2
	movupd	xmmword ptr [rcx + 4*rdi], xmm0
	movupd	xmmword ptr [rcx + 4*rdi + 16], xmm1
.LBB3_483:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_484
.LBB3_490:
	xor	edi, edi
.LBB3_491:
	test	r8b, 1
	je	.LBB3_493
# %bb.492:
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	pxor	xmm2, xmm2
	pxor	xmm3, xmm3
	psubq	xmm3, xmm0
	psubq	xmm2, xmm1
	movdqu	xmmword ptr [rcx + 8*rdi], xmm3
	movdqu	xmmword ptr [rcx + 8*rdi + 16], xmm2
.LBB3_493:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_494
.LBB3_498:
	xor	edi, edi
.LBB3_499:
	test	r8b, 1
	je	.LBB3_501
# %bb.500:
	movdqu	xmm0, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	pabsd	xmm0, xmm0
	pabsd	xmm1, xmm1
	movdqu	xmmword ptr [rcx + 4*rdi], xmm0
	movdqu	xmmword ptr [rcx + 4*rdi + 16], xmm1
.LBB3_501:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_502
.LBB3_506:
	xor	edi, edi
.LBB3_507:
	test	r8b, 1
	je	.LBB3_509
# %bb.508:
	movdqu	xmm0, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	pxor	xmm2, xmm2
	pxor	xmm3, xmm3
	psubd	xmm3, xmm0
	psubd	xmm2, xmm1
	movdqu	xmmword ptr [rcx + 4*rdi], xmm3
	movdqu	xmmword ptr [rcx + 4*rdi + 16], xmm2
.LBB3_509:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_510
.LBB3_514:
	xor	edi, edi
.LBB3_515:
	test	r8b, 1
	je	.LBB3_517
# %bb.516:
	movdqu	xmm0, xmmword ptr [rdx + rdi]
	movdqu	xmm1, xmmword ptr [rdx + rdi + 16]
	pxor	xmm2, xmm2
	pxor	xmm3, xmm3
	psubb	xmm3, xmm0
	psubb	xmm2, xmm1
	movdqu	xmmword ptr [rcx + rdi], xmm3
	movdqu	xmmword ptr [rcx + rdi + 16], xmm2
.LBB3_517:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_518
.LBB3_522:
	xor	edi, edi
.LBB3_523:
	test	r8b, 1
	je	.LBB3_525
# %bb.524:
	movdqu	xmm0, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	pxor	xmm2, xmm2
	pcmpeqd	xmm0, xmm2
	movdqa	xmm3, xmmword ptr [rip + .LCPI3_3] # xmm3 = [1,1,1,1]
	pandn	xmm0, xmm3
	pcmpeqd	xmm1, xmm2
	pandn	xmm1, xmm3
	movdqu	xmmword ptr [rcx + 4*rdi], xmm0
	movdqu	xmmword ptr [rcx + 4*rdi + 16], xmm1
.LBB3_525:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_526
.LBB3_530:
	xor	edi, edi
.LBB3_531:
	test	r8b, 1
	je	.LBB3_533
# %bb.532:
	movupd	xmm0, xmmword ptr [rdx + 8*rdi]
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	movapd	xmm2, xmmword ptr [rip + .LCPI3_0] # xmm2 = [-0.0E+0,-0.0E+0]
	xorpd	xmm0, xmm2
	xorpd	xmm1, xmm2
	movupd	xmmword ptr [rcx + 8*rdi], xmm0
	movupd	xmmword ptr [rcx + 8*rdi + 16], xmm1
.LBB3_533:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_534
.LBB3_540:
	xor	edi, edi
.LBB3_541:
	test	r8b, 1
	je	.LBB3_543
# %bb.542:
	movupd	xmm0, xmmword ptr [rdx + 8*rdi]
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	movapd	xmm2, xmmword ptr [rip + .LCPI3_0] # xmm2 = [-0.0E+0,-0.0E+0]
	xorpd	xmm0, xmm2
	xorpd	xmm1, xmm2
	movupd	xmmword ptr [rcx + 8*rdi], xmm0
	movupd	xmmword ptr [rcx + 8*rdi + 16], xmm1
.LBB3_543:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_544
.LBB3_550:
	xor	edi, edi
.LBB3_551:
	test	r8b, 1
	je	.LBB3_553
# %bb.552:
	movdqu	xmm1, xmmword ptr [rdx + rdi]
	movdqu	xmm2, xmmword ptr [rdx + rdi + 16]
	pxor	xmm3, xmm3
	movdqa	xmm4, xmmword ptr [rip + .LCPI3_6] # xmm4 = [1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]
	movdqa	xmm0, xmm4
	pcmpgtb	xmm0, xmm1
	movdqa	xmm5, xmm1
	pcmpeqb	xmm5, xmm3
	pcmpeqd	xmm1, xmm1
	pxor	xmm5, xmm1
	pcmpeqb	xmm3, xmm2
	pxor	xmm3, xmm1
	movdqa	xmm1, xmm4
	pcmpgtb	xmm1, xmm2
	movdqa	xmm2, xmm4
	pblendvb	xmm2, xmm5, xmm0
	movdqa	xmm0, xmm1
	pblendvb	xmm4, xmm3, xmm0
	movdqu	xmmword ptr [rcx + rdi], xmm2
	movdqu	xmmword ptr [rcx + rdi + 16], xmm4
.LBB3_553:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_554
.LBB3_559:
	xor	edi, edi
.LBB3_560:
	test	r8b, 1
	je	.LBB3_562
# %bb.561:
	movdqu	xmm0, xmmword ptr [rdx + rdi]
	movdqu	xmm1, xmmword ptr [rdx + rdi + 16]
	pxor	xmm2, xmm2
	pxor	xmm3, xmm3
	psubb	xmm3, xmm0
	psubb	xmm2, xmm1
	movdqu	xmmword ptr [rcx + rdi], xmm3
	movdqu	xmmword ptr [rcx + rdi + 16], xmm2
.LBB3_562:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_563
.LBB3_567:
	xor	edi, edi
.LBB3_568:
	test	r8b, 1
	je	.LBB3_570
# %bb.569:
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	pxor	xmm2, xmm2
	pcmpeqq	xmm0, xmm2
	movdqa	xmm3, xmmword ptr [rip + .LCPI3_4] # xmm3 = [1,1]
	pandn	xmm0, xmm3
	pcmpeqq	xmm1, xmm2
	pandn	xmm1, xmm3
	movdqu	xmmword ptr [rcx + 8*rdi], xmm0
	movdqu	xmmword ptr [rcx + 8*rdi + 16], xmm1
.LBB3_570:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_571
.LBB3_575:
	xor	edi, edi
.LBB3_576:
	test	r8b, 1
	je	.LBB3_578
# %bb.577:
	movdqu	xmm0, xmmword ptr [rdx + 2*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi + 16]
	pxor	xmm2, xmm2
	pcmpeqw	xmm0, xmm2
	movdqa	xmm3, xmmword ptr [rip + .LCPI3_5] # xmm3 = [1,1,1,1,1,1,1,1]
	pandn	xmm0, xmm3
	pcmpeqw	xmm1, xmm2
	pandn	xmm1, xmm3
	movdqu	xmmword ptr [rcx + 2*rdi], xmm0
	movdqu	xmmword ptr [rcx + 2*rdi + 16], xmm1
.LBB3_578:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_579
.LBB3_583:
	xor	edi, edi
.LBB3_584:
	test	r8b, 1
	je	.LBB3_586
# %bb.585:
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 2*rdi + 16]
	pxor	xmm3, xmm3
	movdqa	xmm4, xmmword ptr [rip + .LCPI3_5] # xmm4 = [1,1,1,1,1,1,1,1]
	movdqa	xmm0, xmm4
	pcmpgtw	xmm0, xmm1
	movdqa	xmm5, xmm1
	pcmpeqw	xmm5, xmm3
	pcmpeqd	xmm1, xmm1
	pxor	xmm5, xmm1
	pcmpeqw	xmm3, xmm2
	pxor	xmm3, xmm1
	movdqa	xmm1, xmm4
	pcmpgtw	xmm1, xmm2
	movdqa	xmm2, xmm4
	pblendvb	xmm2, xmm5, xmm0
	movdqa	xmm0, xmm1
	pblendvb	xmm4, xmm3, xmm0
	movdqu	xmmword ptr [rcx + 2*rdi], xmm2
	movdqu	xmmword ptr [rcx + 2*rdi + 16], xmm4
.LBB3_586:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_587
.LBB3_592:
	xor	edi, edi
.LBB3_593:
	test	r8b, 1
	je	.LBB3_595
# %bb.594:
	movdqu	xmm0, xmmword ptr [rdx + 2*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi + 16]
	pxor	xmm2, xmm2
	pxor	xmm3, xmm3
	psubw	xmm3, xmm0
	psubw	xmm2, xmm1
	movdqu	xmmword ptr [rcx + 2*rdi], xmm3
	movdqu	xmmword ptr [rcx + 2*rdi + 16], xmm2
.LBB3_595:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_596
.LBB3_600:
	xor	edi, edi
.LBB3_601:
	test	r8b, 1
	je	.LBB3_603
# %bb.602:
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 8*rdi + 16]
	pxor	xmm3, xmm3
	movdqa	xmm4, xmmword ptr [rip + .LCPI3_4] # xmm4 = [1,1]
	movdqa	xmm0, xmm4
	pcmpgtq	xmm0, xmm1
	movdqa	xmm5, xmm1
	pcmpeqq	xmm5, xmm3
	pcmpeqd	xmm1, xmm1
	pxor	xmm5, xmm1
	pcmpeqq	xmm3, xmm2
	pxor	xmm3, xmm1
	movdqa	xmm1, xmm4
	pcmpgtq	xmm1, xmm2
	movdqa	xmm2, xmm4
	blendvpd	xmm2, xmm5, xmm0
	movdqa	xmm0, xmm1
	blendvpd	xmm4, xmm3, xmm0
	movupd	xmmword ptr [rcx + 8*rdi], xmm2
	movupd	xmmword ptr [rcx + 8*rdi + 16], xmm4
.LBB3_603:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_604
.LBB3_609:
	xor	edi, edi
.LBB3_610:
	test	r8b, 1
	je	.LBB3_612
# %bb.611:
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	pxor	xmm2, xmm2
	pxor	xmm3, xmm3
	psubq	xmm3, xmm0
	psubq	xmm2, xmm1
	movdqu	xmmword ptr [rcx + 8*rdi], xmm3
	movdqu	xmmword ptr [rcx + 8*rdi + 16], xmm2
.LBB3_612:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_613
.LBB3_617:
	xor	edi, edi
.LBB3_618:
	test	r8b, 1
	je	.LBB3_620
# %bb.619:
	movupd	xmm0, xmmword ptr [rdx + 4*rdi]
	movupd	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	movapd	xmm2, xmmword ptr [rip + .LCPI3_7] # xmm2 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
	xorpd	xmm0, xmm2
	xorpd	xmm1, xmm2
	movupd	xmmword ptr [rcx + 4*rdi], xmm0
	movupd	xmmword ptr [rcx + 4*rdi + 16], xmm1
.LBB3_620:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_621
.LBB3_627:
	xor	edi, edi
.LBB3_628:
	test	r8b, 1
	je	.LBB3_630
# %bb.629:
	movupd	xmm0, xmmword ptr [rdx + 4*rdi]
	movupd	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	movapd	xmm2, xmmword ptr [rip + .LCPI3_7] # xmm2 = [-0.0E+0,-0.0E+0,-0.0E+0,-0.0E+0]
	xorpd	xmm0, xmm2
	xorpd	xmm1, xmm2
	movupd	xmmword ptr [rcx + 4*rdi], xmm0
	movupd	xmmword ptr [rcx + 4*rdi + 16], xmm1
.LBB3_630:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_631
.LBB3_637:
	xor	edi, edi
.LBB3_638:
	test	r8b, 1
	je	.LBB3_640
# %bb.639:
	movdqu	xmm0, xmmword ptr [rdx + rdi]
	movdqu	xmm1, xmmword ptr [rdx + rdi + 16]
	pxor	xmm2, xmm2
	pcmpeqb	xmm0, xmm2
	movdqa	xmm3, xmmword ptr [rip + .LCPI3_6] # xmm3 = [1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]
	pandn	xmm0, xmm3
	pcmpeqb	xmm1, xmm2
	pandn	xmm1, xmm3
	movdqu	xmmword ptr [rcx + rdi], xmm0
	movdqu	xmmword ptr [rcx + rdi + 16], xmm1
.LBB3_640:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_641
.LBB3_645:
	xor	edi, edi
.LBB3_646:
	test	r8b, 1
	je	.LBB3_648
# %bb.647:
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 4*rdi + 16]
	pxor	xmm3, xmm3
	movdqa	xmm4, xmmword ptr [rip + .LCPI3_3] # xmm4 = [1,1,1,1]
	movdqa	xmm0, xmm4
	pcmpgtd	xmm0, xmm1
	movdqa	xmm5, xmm1
	pcmpeqd	xmm5, xmm3
	pcmpeqd	xmm1, xmm1
	pxor	xmm5, xmm1
	pcmpeqd	xmm3, xmm2
	pxor	xmm3, xmm1
	movdqa	xmm1, xmm4
	pcmpgtd	xmm1, xmm2
	movdqa	xmm2, xmm4
	blendvps	xmm2, xmm5, xmm0
	movdqa	xmm0, xmm1
	blendvps	xmm4, xmm3, xmm0
	movups	xmmword ptr [rcx + 4*rdi], xmm2
	movups	xmmword ptr [rcx + 4*rdi + 16], xmm4
.LBB3_648:
	cmp	rsi, r9
	je	.LBB3_662
	jmp	.LBB3_649
.LBB3_654:
	xor	edi, edi
.LBB3_655:
	test	r8b, 1
	je	.LBB3_657
# %bb.656:
	movdqu	xmm0, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	pxor	xmm2, xmm2
	pxor	xmm3, xmm3
	psubd	xmm3, xmm0
	psubd	xmm2, xmm1
	movdqu	xmmword ptr [rcx + 4*rdi], xmm3
	movdqu	xmmword ptr [rcx + 4*rdi + 16], xmm2
.LBB3_657:
	cmp	rsi, r9
	jne	.LBB3_658
.LBB3_662:
	mov	rsp, rbp
	pop	rbp
	ret
.Lfunc_end3:
	.size	arithmetic_unary_same_types_sse4, .Lfunc_end3-arithmetic_unary_same_types_sse4
                                        # -- End function
	.section	.rodata.cst16,"aM",@progbits,16
	.p2align	4                               # -- Begin function arithmetic_unary_diff_type_sse4
.LCPI4_0:
	.quad	0x8000000000000000              # double -0
	.quad	0x8000000000000000              # double -0
.LCPI4_1:
	.quad	0x3ff0000000000000              # double 1
	.quad	0x3ff0000000000000              # double 1
.LCPI4_4:
	.byte	0                               # 0x0
	.byte	4                               # 0x4
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
.LCPI4_5:
	.long	1                               # 0x1
	.long	1                               # 0x1
	.zero	4
	.zero	4
.LCPI4_6:
	.long	1                               # 0x1
	.long	1                               # 0x1
	.long	1                               # 0x1
	.long	1                               # 0x1
.LCPI4_8:
	.long	0x4f000000                      # float 2.14748365E+9
	.long	0x4f000000                      # float 2.14748365E+9
	.long	0x4f000000                      # float 2.14748365E+9
	.long	0x4f000000                      # float 2.14748365E+9
.LCPI4_9:
	.long	2147483648                      # 0x80000000
	.long	2147483648                      # 0x80000000
	.long	2147483648                      # 0x80000000
	.long	2147483648                      # 0x80000000
.LCPI4_13:
	.quad	1                               # 0x1
	.quad	1                               # 0x1
.LCPI4_14:
	.short	1                               # 0x1
	.short	1                               # 0x1
	.zero	2
	.zero	2
	.zero	2
	.zero	2
	.zero	2
	.zero	2
.LCPI4_15:
	.byte	1                               # 0x1
	.byte	1                               # 0x1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
.LCPI4_16:
	.long	0x3f800000                      # float 1
	.long	0x3f800000                      # float 1
	.long	0x3f800000                      # float 1
	.long	0x3f800000                      # float 1
.LCPI4_17:
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.zero	2
	.zero	2
	.zero	2
	.zero	2
.LCPI4_18:
	.byte	1                               # 0x1
	.byte	1                               # 0x1
	.byte	1                               # 0x1
	.byte	1                               # 0x1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
.LCPI4_19:
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
	.short	1                               # 0x1
.LCPI4_20:
	.byte	1                               # 0x1
	.byte	1                               # 0x1
	.byte	1                               # 0x1
	.byte	1                               # 0x1
	.byte	1                               # 0x1
	.byte	1                               # 0x1
	.byte	1                               # 0x1
	.byte	1                               # 0x1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
.LCPI4_21:
	.zero	16,1
	.section	.rodata.cst8,"aM",@progbits,8
	.p2align	3
.LCPI4_2:
	.quad	0x3ff0000000000000              # double 1
.LCPI4_3:
	.quad	0x43e0000000000000              # double 9.2233720368547758E+18
.LCPI4_12:
	.quad	0xbff0000000000000              # double -1
	.section	.rodata.cst4,"aM",@progbits,4
	.p2align	2
.LCPI4_7:
	.long	0x5f000000                      # float 9.22337203E+18
.LCPI4_10:
	.long	0xbf800000                      # float -1
.LCPI4_11:
	.long	0x3f800000                      # float 1
	.text
	.globl	arithmetic_unary_diff_type_sse4
	.p2align	4, 0x90
	.type	arithmetic_unary_diff_type_sse4,@function
arithmetic_unary_diff_type_sse4:        # @arithmetic_unary_diff_type_sse4
# %bb.0:
	push	rbp
	mov	rbp, rsp
	push	r14
	push	rbx
	and	rsp, -8
                                        # kill: def $esi killed $esi def $rsi
	cmp	dl, 20
	jne	.LBB4_498
# %bb.1:
	cmp	edi, 6
	jg	.LBB4_13
# %bb.2:
	cmp	edi, 3
	jle	.LBB4_25
# %bb.3:
	cmp	edi, 4
	je	.LBB4_43
# %bb.4:
	cmp	edi, 5
	je	.LBB4_50
# %bb.5:
	cmp	edi, 6
	jne	.LBB4_498
# %bb.6:
	cmp	esi, 7
	jg	.LBB4_100
# %bb.7:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB4_202
# %bb.8:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB4_205
# %bb.9:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB4_498
# %bb.10:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.11:
	mov	r10d, r9d
	cmp	r9d, 8
	jb	.LBB4_12
# %bb.344:
	lea	rdx, [rcx + 4*r10]
	cmp	rdx, r8
	jbe	.LBB4_346
# %bb.345:
	lea	rdx, [r8 + 4*r10]
	cmp	rdx, rcx
	jbe	.LBB4_346
.LBB4_12:
	xor	edx, edx
.LBB4_904:
	mov	rsi, rdx
	not	rsi
	add	rsi, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB4_906
.LBB4_905:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	cmp	dword ptr [rcx + 4*rdx], 0
	setne	al
	mov	dword ptr [r8 + 4*rdx], eax
	add	rdx, 1
	add	rdi, -1
	jne	.LBB4_905
.LBB4_906:
	cmp	rsi, 3
	jb	.LBB4_498
.LBB4_907:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	cmp	dword ptr [rcx + 4*rdx], 0
	setne	al
	mov	dword ptr [r8 + 4*rdx], eax
	xor	eax, eax
	cmp	dword ptr [rcx + 4*rdx + 4], 0
	setne	al
	mov	dword ptr [r8 + 4*rdx + 4], eax
	xor	eax, eax
	cmp	dword ptr [rcx + 4*rdx + 8], 0
	setne	al
	mov	dword ptr [r8 + 4*rdx + 8], eax
	xor	eax, eax
	cmp	dword ptr [rcx + 4*rdx + 12], 0
	setne	al
	mov	dword ptr [r8 + 4*rdx + 12], eax
	add	rdx, 4
	cmp	r10, rdx
	jne	.LBB4_907
	jmp	.LBB4_498
.LBB4_13:
	cmp	edi, 8
	jle	.LBB4_34
# %bb.14:
	cmp	edi, 9
	je	.LBB4_57
# %bb.15:
	cmp	edi, 11
	je	.LBB4_64
# %bb.16:
	cmp	edi, 12
	jne	.LBB4_498
# %bb.17:
	cmp	esi, 6
	jg	.LBB4_86
# %bb.18:
	cmp	esi, 3
	jle	.LBB4_180
# %bb.19:
	cmp	esi, 4
	je	.LBB4_274
# %bb.20:
	cmp	esi, 5
	je	.LBB4_277
# %bb.21:
	cmp	esi, 6
	jne	.LBB4_498
# %bb.22:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.23:
	mov	r10d, r9d
	cmp	r9d, 4
	jae	.LBB4_480
# %bb.24:
	xor	edx, edx
	jmp	.LBB4_483
.LBB4_25:
	cmp	edi, 2
	je	.LBB4_72
# %bb.26:
	cmp	edi, 3
	jne	.LBB4_498
# %bb.27:
	cmp	esi, 7
	jg	.LBB4_111
# %bb.28:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB4_208
# %bb.29:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB4_211
# %bb.30:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB4_498
# %bb.31:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.32:
	mov	r10d, r9d
	cmp	r9d, 8
	jb	.LBB4_33
# %bb.349:
	lea	rdx, [rcx + r10]
	cmp	rdx, r8
	jbe	.LBB4_351
# %bb.350:
	lea	rdx, [r8 + 4*r10]
	cmp	rdx, rcx
	jbe	.LBB4_351
.LBB4_33:
	xor	edx, edx
.LBB4_912:
	mov	rsi, rdx
	not	rsi
	test	r10b, 1
	je	.LBB4_914
# %bb.913:
	mov	r9b, byte ptr [rcx + rdx]
	xor	edi, edi
	test	r9b, r9b
	setne	dil
	neg	edi
	test	r9b, r9b
	mov	eax, 1
	cmovle	eax, edi
	mov	dword ptr [r8 + 4*rdx], eax
	or	rdx, 1
.LBB4_914:
	add	rsi, r10
	je	.LBB4_498
# %bb.915:
	mov	esi, 1
.LBB4_916:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rcx + rdx]
	xor	edi, edi
	test	al, al
	setne	dil
	neg	edi
	test	al, al
	cmovg	edi, esi
	mov	dword ptr [r8 + 4*rdx], edi
	movzx	eax, byte ptr [rcx + rdx + 1]
	xor	edi, edi
	test	al, al
	setne	dil
	neg	edi
	test	al, al
	cmovg	edi, esi
	mov	dword ptr [r8 + 4*rdx + 4], edi
	add	rdx, 2
	cmp	r10, rdx
	jne	.LBB4_916
	jmp	.LBB4_498
.LBB4_34:
	cmp	edi, 7
	je	.LBB4_79
# %bb.35:
	cmp	edi, 8
	jne	.LBB4_498
# %bb.36:
	cmp	esi, 7
	jg	.LBB4_120
# %bb.37:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB4_214
# %bb.38:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB4_217
# %bb.39:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB4_498
# %bb.40:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.41:
	mov	eax, r9d
	cmp	r9d, 4
	jae	.LBB4_354
# %bb.42:
	xor	edx, edx
	jmp	.LBB4_752
.LBB4_43:
	cmp	esi, 7
	jg	.LBB4_131
# %bb.44:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB4_220
# %bb.45:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB4_223
# %bb.46:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB4_498
# %bb.47:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.48:
	mov	eax, r9d
	cmp	r9d, 8
	jae	.LBB4_357
# %bb.49:
	xor	edx, edx
	jmp	.LBB4_757
.LBB4_50:
	cmp	esi, 7
	jg	.LBB4_142
# %bb.51:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB4_226
# %bb.52:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB4_229
# %bb.53:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB4_498
# %bb.54:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.55:
	mov	r10d, r9d
	cmp	r9d, 8
	jae	.LBB4_360
# %bb.56:
	xor	edx, edx
	jmp	.LBB4_762
.LBB4_57:
	cmp	esi, 7
	jg	.LBB4_151
# %bb.58:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB4_232
# %bb.59:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB4_235
# %bb.60:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB4_498
# %bb.61:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.62:
	mov	r10d, r9d
	cmp	r9d, 4
	jae	.LBB4_363
# %bb.63:
	xor	edx, edx
	jmp	.LBB4_768
.LBB4_64:
	cmp	esi, 6
	jg	.LBB4_93
# %bb.65:
	cmp	esi, 3
	jle	.LBB4_185
# %bb.66:
	cmp	esi, 4
	je	.LBB4_280
# %bb.67:
	cmp	esi, 5
	je	.LBB4_283
# %bb.68:
	cmp	esi, 6
	jne	.LBB4_498
# %bb.69:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.70:
	mov	eax, r9d
	cmp	r9d, 4
	jae	.LBB4_485
# %bb.71:
	xor	edx, edx
	jmp	.LBB4_860
.LBB4_72:
	cmp	esi, 7
	jg	.LBB4_160
# %bb.73:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB4_238
# %bb.74:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB4_241
# %bb.75:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB4_498
# %bb.76:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.77:
	mov	r10d, r9d
	cmp	r9d, 8
	jb	.LBB4_78
# %bb.366:
	lea	rdx, [rcx + r10]
	cmp	rdx, r8
	jbe	.LBB4_368
# %bb.367:
	lea	rdx, [r8 + 4*r10]
	cmp	rdx, rcx
	jbe	.LBB4_368
.LBB4_78:
	xor	edx, edx
.LBB4_921:
	mov	rsi, rdx
	not	rsi
	add	rsi, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB4_923
.LBB4_922:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	cmp	byte ptr [rcx + rdx], 0
	setne	al
	mov	dword ptr [r8 + 4*rdx], eax
	add	rdx, 1
	add	rdi, -1
	jne	.LBB4_922
.LBB4_923:
	cmp	rsi, 3
	jb	.LBB4_498
.LBB4_924:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	cmp	byte ptr [rcx + rdx], 0
	setne	al
	mov	dword ptr [r8 + 4*rdx], eax
	xor	eax, eax
	cmp	byte ptr [rcx + rdx + 1], 0
	setne	al
	mov	dword ptr [r8 + 4*rdx + 4], eax
	xor	eax, eax
	cmp	byte ptr [rcx + rdx + 2], 0
	setne	al
	mov	dword ptr [r8 + 4*rdx + 8], eax
	xor	eax, eax
	cmp	byte ptr [rcx + rdx + 3], 0
	setne	al
	mov	dword ptr [r8 + 4*rdx + 12], eax
	add	rdx, 4
	cmp	r10, rdx
	jne	.LBB4_924
	jmp	.LBB4_498
.LBB4_79:
	cmp	esi, 7
	jg	.LBB4_171
# %bb.80:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB4_244
# %bb.81:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB4_247
# %bb.82:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB4_498
# %bb.83:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.84:
	mov	r11d, r9d
	cmp	r9d, 8
	jb	.LBB4_85
# %bb.371:
	lea	rdx, [rcx + 4*r11]
	cmp	rdx, r8
	jbe	.LBB4_373
# %bb.372:
	lea	rdx, [r8 + 4*r11]
	cmp	rdx, rcx
	jbe	.LBB4_373
.LBB4_85:
	xor	edx, edx
.LBB4_929:
	mov	rsi, rdx
	not	rsi
	test	r11b, 1
	je	.LBB4_931
# %bb.930:
	mov	r9d, dword ptr [rcx + 4*rdx]
	xor	r10d, r10d
	test	r9d, r9d
	setne	r10b
	neg	r10d
	test	r9d, r9d
	mov	edi, 1
	cmovle	edi, r10d
	mov	dword ptr [r8 + 4*rdx], edi
	or	rdx, 1
.LBB4_931:
	add	rsi, r11
	je	.LBB4_498
# %bb.932:
	mov	esi, 1
.LBB4_933:                              # =>This Inner Loop Header: Depth=1
	mov	edi, dword ptr [rcx + 4*rdx]
	xor	eax, eax
	test	edi, edi
	setne	al
	neg	eax
	test	edi, edi
	cmovg	eax, esi
	mov	dword ptr [r8 + 4*rdx], eax
	mov	eax, dword ptr [rcx + 4*rdx + 4]
	xor	edi, edi
	test	eax, eax
	setne	dil
	neg	edi
	test	eax, eax
	cmovg	edi, esi
	mov	dword ptr [r8 + 4*rdx + 4], edi
	add	rdx, 2
	cmp	r11, rdx
	jne	.LBB4_933
	jmp	.LBB4_498
.LBB4_86:
	cmp	esi, 8
	jle	.LBB4_190
# %bb.87:
	cmp	esi, 9
	je	.LBB4_286
# %bb.88:
	cmp	esi, 11
	je	.LBB4_289
# %bb.89:
	cmp	esi, 12
	jne	.LBB4_498
# %bb.90:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.91:
	mov	eax, r9d
	cmp	r9d, 4
	jb	.LBB4_92
# %bb.488:
	lea	rdx, [rcx + 8*rax]
	cmp	rdx, r8
	jbe	.LBB4_490
# %bb.489:
	lea	rdx, [r8 + 8*rax]
	cmp	rdx, rcx
	jbe	.LBB4_490
.LBB4_92:
	xor	edx, edx
.LBB4_493:
	mov	rsi, rdx
	not	rsi
	test	al, 1
	je	.LBB4_495
# %bb.494:
	movsd	xmm0, qword ptr [rcx + 8*rdx]   # xmm0 = mem[0],zero
	movapd	xmm1, xmmword ptr [rip + .LCPI4_0] # xmm1 = [-0.0E+0,-0.0E+0]
	andpd	xmm1, xmm0
	movsd	xmm2, qword ptr [rip + .LCPI4_2] # xmm2 = mem[0],zero
	orpd	xmm2, xmm1
	xorpd	xmm1, xmm1
	cmpeqsd	xmm1, xmm0
	andnpd	xmm1, xmm2
	movapd	xmm2, xmm0
	cmpunordsd	xmm2, xmm0
	andpd	xmm0, xmm2
	andnpd	xmm2, xmm1
	orpd	xmm2, xmm0
	movlpd	qword ptr [r8 + 8*rdx], xmm2
	or	rdx, 1
.LBB4_495:
	add	rsi, rax
	je	.LBB4_498
# %bb.496:
	movapd	xmm0, xmmword ptr [rip + .LCPI4_0] # xmm0 = [-0.0E+0,-0.0E+0]
	movsd	xmm1, qword ptr [rip + .LCPI4_2] # xmm1 = mem[0],zero
	xorpd	xmm2, xmm2
.LBB4_497:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm3, qword ptr [rcx + 8*rdx]   # xmm3 = mem[0],zero
	movapd	xmm4, xmm3
	andpd	xmm4, xmm0
	orpd	xmm4, xmm1
	movapd	xmm5, xmm3
	cmpeqsd	xmm5, xmm2
	andnpd	xmm5, xmm4
	movapd	xmm4, xmm3
	cmpunordsd	xmm4, xmm3
	andpd	xmm3, xmm4
	andnpd	xmm4, xmm5
	orpd	xmm4, xmm3
	movlpd	qword ptr [r8 + 8*rdx], xmm4
	movsd	xmm3, qword ptr [rcx + 8*rdx + 8] # xmm3 = mem[0],zero
	movapd	xmm4, xmm3
	andpd	xmm4, xmm0
	orpd	xmm4, xmm1
	movapd	xmm5, xmm3
	cmpeqsd	xmm5, xmm2
	andnpd	xmm5, xmm4
	movapd	xmm4, xmm3
	cmpunordsd	xmm4, xmm3
	andpd	xmm3, xmm4
	andnpd	xmm4, xmm5
	orpd	xmm4, xmm3
	movlpd	qword ptr [r8 + 8*rdx + 8], xmm4
	add	rdx, 2
	cmp	rax, rdx
	jne	.LBB4_497
	jmp	.LBB4_498
.LBB4_93:
	cmp	esi, 8
	jle	.LBB4_195
# %bb.94:
	cmp	esi, 9
	je	.LBB4_292
# %bb.95:
	cmp	esi, 11
	je	.LBB4_297
# %bb.96:
	cmp	esi, 12
	jne	.LBB4_498
# %bb.97:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.98:
	mov	eax, r9d
	cmp	r9d, 4
	jae	.LBB4_499
# %bb.99:
	xor	edx, edx
	jmp	.LBB4_502
.LBB4_100:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB4_250
# %bb.101:
	cmp	esi, 11
	je	.LBB4_300
# %bb.102:
	cmp	esi, 12
	jne	.LBB4_498
# %bb.103:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.104:
	mov	edx, r9d
	lea	rsi, [rdx - 1]
	mov	eax, edx
	and	eax, 3
	cmp	rsi, 3
	jae	.LBB4_506
# %bb.105:
	xor	esi, esi
.LBB4_106:
	test	rax, rax
	je	.LBB4_498
# %bb.107:
	lea	rdx, [r8 + 8*rsi]
	lea	rcx, [rcx + 4*rsi]
	xor	esi, esi
	movsd	xmm0, qword ptr [rip + .LCPI4_2] # xmm0 = mem[0],zero
	jmp	.LBB4_109
.LBB4_108:                              #   in Loop: Header=BB4_109 Depth=1
	movsd	qword ptr [rdx + 8*rsi], xmm1
	add	rsi, 1
	cmp	rax, rsi
	je	.LBB4_498
.LBB4_109:                              # =>This Inner Loop Header: Depth=1
	cmp	dword ptr [rcx + 4*rsi], 0
	movapd	xmm1, xmm0
	jne	.LBB4_108
# %bb.110:                              #   in Loop: Header=BB4_109 Depth=1
	xorpd	xmm1, xmm1
	jmp	.LBB4_108
.LBB4_111:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB4_253
# %bb.112:
	cmp	esi, 11
	je	.LBB4_303
# %bb.113:
	cmp	esi, 12
	jne	.LBB4_498
# %bb.114:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.115:
	mov	edx, r9d
	cmp	r9d, 1
	jne	.LBB4_516
# %bb.116:
	xor	eax, eax
.LBB4_117:
	test	dl, 1
	je	.LBB4_498
# %bb.118:
	cmp	byte ptr [rcx + rax], 0
	jne	.LBB4_797
.LBB4_119:
	xorpd	xmm0, xmm0
	jmp	.LBB4_798
.LBB4_120:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB4_256
# %bb.121:
	cmp	esi, 11
	je	.LBB4_306
# %bb.122:
	cmp	esi, 12
	jne	.LBB4_498
# %bb.123:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.124:
	mov	edx, r9d
	lea	rsi, [rdx - 1]
	mov	eax, edx
	and	eax, 3
	cmp	rsi, 3
	jae	.LBB4_526
# %bb.125:
	xor	esi, esi
.LBB4_126:
	test	rax, rax
	je	.LBB4_498
# %bb.127:
	lea	rdx, [r8 + 8*rsi]
	lea	rcx, [rcx + 8*rsi]
	xor	esi, esi
	movsd	xmm0, qword ptr [rip + .LCPI4_2] # xmm0 = mem[0],zero
	jmp	.LBB4_129
.LBB4_128:                              #   in Loop: Header=BB4_129 Depth=1
	movsd	qword ptr [rdx + 8*rsi], xmm1
	add	rsi, 1
	cmp	rax, rsi
	je	.LBB4_498
.LBB4_129:                              # =>This Inner Loop Header: Depth=1
	cmp	qword ptr [rcx + 8*rsi], 0
	movapd	xmm1, xmm0
	jne	.LBB4_128
# %bb.130:                              #   in Loop: Header=BB4_129 Depth=1
	xorpd	xmm1, xmm1
	jmp	.LBB4_128
.LBB4_131:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB4_259
# %bb.132:
	cmp	esi, 11
	je	.LBB4_314
# %bb.133:
	cmp	esi, 12
	jne	.LBB4_498
# %bb.134:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.135:
	mov	edx, r9d
	lea	rsi, [rdx - 1]
	mov	eax, edx
	and	eax, 3
	cmp	rsi, 3
	jae	.LBB4_536
# %bb.136:
	xor	esi, esi
.LBB4_137:
	test	rax, rax
	je	.LBB4_498
# %bb.138:
	lea	rdx, [r8 + 8*rsi]
	lea	rcx, [rcx + 2*rsi]
	xor	esi, esi
	movsd	xmm0, qword ptr [rip + .LCPI4_2] # xmm0 = mem[0],zero
	jmp	.LBB4_140
.LBB4_139:                              #   in Loop: Header=BB4_140 Depth=1
	movsd	qword ptr [rdx + 8*rsi], xmm1
	add	rsi, 1
	cmp	rax, rsi
	je	.LBB4_498
.LBB4_140:                              # =>This Inner Loop Header: Depth=1
	cmp	word ptr [rcx + 2*rsi], 0
	movapd	xmm1, xmm0
	jne	.LBB4_139
# %bb.141:                              #   in Loop: Header=BB4_140 Depth=1
	xorpd	xmm1, xmm1
	jmp	.LBB4_139
.LBB4_142:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB4_262
# %bb.143:
	cmp	esi, 11
	je	.LBB4_317
# %bb.144:
	cmp	esi, 12
	jne	.LBB4_498
# %bb.145:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.146:
	mov	edx, r9d
	cmp	r9d, 1
	jne	.LBB4_546
# %bb.147:
	xor	eax, eax
.LBB4_148:
	test	dl, 1
	je	.LBB4_498
# %bb.149:
	cmp	word ptr [rcx + 2*rax], 0
	je	.LBB4_119
.LBB4_797:
	movsd	xmm0, qword ptr [rip + .LCPI4_12] # xmm0 = mem[0],zero
.LBB4_798:
	jle	.LBB4_800
# %bb.799:
	movsd	xmm0, qword ptr [rip + .LCPI4_2] # xmm0 = mem[0],zero
.LBB4_800:
	movsd	qword ptr [r8 + 8*rax], xmm0
	jmp	.LBB4_498
.LBB4_151:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB4_265
# %bb.152:
	cmp	esi, 11
	je	.LBB4_320
# %bb.153:
	cmp	esi, 12
	jne	.LBB4_498
# %bb.154:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.155:
	mov	edx, r9d
	cmp	r9d, 1
	jne	.LBB4_556
# %bb.156:
	xor	eax, eax
.LBB4_157:
	test	dl, 1
	je	.LBB4_498
# %bb.158:
	cmp	qword ptr [rcx + 8*rax], 0
	je	.LBB4_119
	jmp	.LBB4_797
.LBB4_160:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB4_268
# %bb.161:
	cmp	esi, 11
	je	.LBB4_326
# %bb.162:
	cmp	esi, 12
	jne	.LBB4_498
# %bb.163:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.164:
	mov	edx, r9d
	lea	rsi, [rdx - 1]
	mov	eax, edx
	and	eax, 3
	cmp	rsi, 3
	jae	.LBB4_566
# %bb.165:
	xor	esi, esi
.LBB4_166:
	test	rax, rax
	je	.LBB4_498
# %bb.167:
	lea	rdx, [r8 + 8*rsi]
	add	rcx, rsi
	xor	esi, esi
	movsd	xmm0, qword ptr [rip + .LCPI4_2] # xmm0 = mem[0],zero
	jmp	.LBB4_169
.LBB4_168:                              #   in Loop: Header=BB4_169 Depth=1
	movsd	qword ptr [rdx + 8*rsi], xmm1
	add	rsi, 1
	cmp	rax, rsi
	je	.LBB4_498
.LBB4_169:                              # =>This Inner Loop Header: Depth=1
	cmp	byte ptr [rcx + rsi], 0
	movapd	xmm1, xmm0
	jne	.LBB4_168
# %bb.170:                              #   in Loop: Header=BB4_169 Depth=1
	xorpd	xmm1, xmm1
	jmp	.LBB4_168
.LBB4_171:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB4_271
# %bb.172:
	cmp	esi, 11
	je	.LBB4_329
# %bb.173:
	cmp	esi, 12
	jne	.LBB4_498
# %bb.174:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.175:
	mov	edx, r9d
	cmp	r9d, 1
	jne	.LBB4_576
# %bb.176:
	xor	eax, eax
.LBB4_177:
	test	dl, 1
	je	.LBB4_498
# %bb.178:
	cmp	dword ptr [rcx + 4*rax], 0
	je	.LBB4_119
	jmp	.LBB4_797
.LBB4_180:
	cmp	esi, 2
	je	.LBB4_332
# %bb.181:
	cmp	esi, 3
	jne	.LBB4_498
# %bb.182:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.183:
	mov	eax, r9d
	cmp	r9d, 4
	jb	.LBB4_184
# %bb.586:
	lea	rdx, [rcx + 8*rax]
	cmp	rdx, r8
	jbe	.LBB4_588
# %bb.587:
	lea	rdx, [r8 + rax]
	cmp	rdx, rcx
	jbe	.LBB4_588
.LBB4_184:
	xor	edx, edx
.LBB4_591:
	mov	rsi, rdx
	not	rsi
	test	al, 1
	je	.LBB4_593
# %bb.592:
	movsd	xmm0, qword ptr [rcx + 8*rdx]   # xmm0 = mem[0],zero
	movapd	xmm1, xmmword ptr [rip + .LCPI4_0] # xmm1 = [-0.0E+0,-0.0E+0]
	andpd	xmm1, xmm0
	movsd	xmm2, qword ptr [rip + .LCPI4_2] # xmm2 = mem[0],zero
	orpd	xmm2, xmm1
	xorpd	xmm1, xmm1
	cmpeqsd	xmm1, xmm0
	andnpd	xmm1, xmm2
	movapd	xmm2, xmm0
	cmpunordsd	xmm2, xmm0
	andpd	xmm0, xmm2
	andnpd	xmm2, xmm1
	orpd	xmm2, xmm0
	cvttsd2si	edi, xmm2
	mov	byte ptr [r8 + rdx], dil
	or	rdx, 1
.LBB4_593:
	add	rsi, rax
	je	.LBB4_498
# %bb.594:
	movapd	xmm0, xmmword ptr [rip + .LCPI4_0] # xmm0 = [-0.0E+0,-0.0E+0]
	movsd	xmm1, qword ptr [rip + .LCPI4_2] # xmm1 = mem[0],zero
	xorpd	xmm2, xmm2
.LBB4_595:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm3, qword ptr [rcx + 8*rdx]   # xmm3 = mem[0],zero
	movapd	xmm4, xmm3
	andpd	xmm4, xmm0
	orpd	xmm4, xmm1
	movapd	xmm5, xmm3
	cmpeqsd	xmm5, xmm2
	andnpd	xmm5, xmm4
	movapd	xmm4, xmm3
	cmpunordsd	xmm4, xmm3
	andpd	xmm3, xmm4
	andnpd	xmm4, xmm5
	orpd	xmm4, xmm3
	cvttsd2si	esi, xmm4
	mov	byte ptr [r8 + rdx], sil
	movsd	xmm3, qword ptr [rcx + 8*rdx + 8] # xmm3 = mem[0],zero
	movapd	xmm4, xmm3
	andpd	xmm4, xmm0
	orpd	xmm4, xmm1
	movapd	xmm5, xmm3
	cmpeqsd	xmm5, xmm2
	andnpd	xmm5, xmm4
	movapd	xmm4, xmm3
	cmpunordsd	xmm4, xmm3
	andpd	xmm3, xmm4
	andnpd	xmm4, xmm5
	orpd	xmm4, xmm3
	cvttsd2si	esi, xmm4
	mov	byte ptr [r8 + rdx + 1], sil
	add	rdx, 2
	cmp	rax, rdx
	jne	.LBB4_595
	jmp	.LBB4_498
.LBB4_185:
	cmp	esi, 2
	je	.LBB4_335
# %bb.186:
	cmp	esi, 3
	jne	.LBB4_498
# %bb.187:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.188:
	mov	eax, r9d
	cmp	r9d, 8
	jb	.LBB4_189
# %bb.596:
	lea	rdx, [rcx + 4*rax]
	cmp	rdx, r8
	jbe	.LBB4_598
# %bb.597:
	lea	rdx, [r8 + rax]
	cmp	rdx, rcx
	jbe	.LBB4_598
.LBB4_189:
	xor	edx, edx
.LBB4_601:
	pxor	xmm0, xmm0
.LBB4_602:                              # =>This Inner Loop Header: Depth=1
	movss	xmm1, dword ptr [rcx + 4*rdx]   # xmm1 = mem[0],zero,zero,zero
	ucomiss	xmm1, xmm1
	jp	.LBB4_604
# %bb.603:                              #   in Loop: Header=BB4_602 Depth=1
	movmskps	esi, xmm1
	and	esi, 1
	neg	esi
	or	esi, 1
	xorps	xmm2, xmm2
	cvtsi2ss	xmm2, esi
	cmpeqss	xmm1, xmm0
	andnps	xmm1, xmm2
.LBB4_604:                              #   in Loop: Header=BB4_602 Depth=1
	cvttss2si	esi, xmm1
	mov	byte ptr [r8 + rdx], sil
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_602
	jmp	.LBB4_498
.LBB4_190:
	cmp	esi, 7
	je	.LBB4_338
# %bb.191:
	cmp	esi, 8
	jne	.LBB4_498
# %bb.192:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.193:
	mov	r10d, r9d
	movabs	r11, -9223372036854775808
	cmp	r9d, 1
	jne	.LBB4_605
# %bb.194:
	xor	esi, esi
	jmp	.LBB4_812
.LBB4_195:
	cmp	esi, 7
	je	.LBB4_341
# %bb.196:
	cmp	esi, 8
	jne	.LBB4_498
# %bb.197:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.198:
	mov	eax, r9d
	xor	edx, edx
	movss	xmm0, dword ptr [rip + .LCPI4_7] # xmm0 = mem[0],zero,zero,zero
	movabs	r9, -9223372036854775808
	xorps	xmm1, xmm1
.LBB4_199:                              # =>This Inner Loop Header: Depth=1
	movss	xmm2, dword ptr [rcx + 4*rdx]   # xmm2 = mem[0],zero,zero,zero
	ucomiss	xmm2, xmm2
	jp	.LBB4_201
# %bb.200:                              #   in Loop: Header=BB4_199 Depth=1
	movmskps	edi, xmm2
	and	edi, 1
	neg	edi
	or	edi, 1
	xorps	xmm3, xmm3
	cvtsi2ss	xmm3, edi
	cmpeqss	xmm2, xmm1
	andnps	xmm2, xmm3
.LBB4_201:                              #   in Loop: Header=BB4_199 Depth=1
	movaps	xmm3, xmm2
	subss	xmm3, xmm0
	cvttss2si	rdi, xmm3
	xor	rdi, r9
	cvttss2si	rsi, xmm2
	ucomiss	xmm2, xmm0
	cmovae	rsi, rdi
	mov	qword ptr [r8 + 8*rdx], rsi
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_199
	jmp	.LBB4_498
.LBB4_202:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.203:
	mov	eax, r9d
	cmp	r9d, 8
	jb	.LBB4_204
# %bb.376:
	lea	rdx, [rcx + 4*rax]
	cmp	rdx, r8
	jbe	.LBB4_378
# %bb.377:
	lea	rdx, [r8 + rax]
	cmp	rdx, rcx
	jbe	.LBB4_378
.LBB4_204:
	xor	edx, edx
.LBB4_938:
	mov	rsi, rdx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB4_940
.LBB4_939:                              # =>This Inner Loop Header: Depth=1
	cmp	dword ptr [rcx + 4*rdx], 0
	setne	byte ptr [r8 + rdx]
	add	rdx, 1
	add	rdi, -1
	jne	.LBB4_939
.LBB4_940:
	cmp	rsi, 3
	jb	.LBB4_498
.LBB4_941:                              # =>This Inner Loop Header: Depth=1
	cmp	dword ptr [rcx + 4*rdx], 0
	setne	byte ptr [r8 + rdx]
	cmp	dword ptr [rcx + 4*rdx + 4], 0
	setne	byte ptr [r8 + rdx + 1]
	cmp	dword ptr [rcx + 4*rdx + 8], 0
	setne	byte ptr [r8 + rdx + 2]
	cmp	dword ptr [rcx + 4*rdx + 12], 0
	setne	byte ptr [r8 + rdx + 3]
	add	rdx, 4
	cmp	rax, rdx
	jne	.LBB4_941
	jmp	.LBB4_498
.LBB4_205:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.206:
	mov	eax, r9d
	cmp	r9d, 8
	jae	.LBB4_381
# %bb.207:
	xor	edx, edx
	jmp	.LBB4_774
.LBB4_208:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.209:
	mov	r10d, r9d
	cmp	r9d, 32
	jb	.LBB4_210
# %bb.384:
	lea	rdx, [rcx + r10]
	cmp	rdx, r8
	jbe	.LBB4_386
# %bb.385:
	lea	rdx, [r8 + r10]
	cmp	rdx, rcx
	jbe	.LBB4_386
.LBB4_210:
	xor	esi, esi
.LBB4_946:
	mov	rax, rsi
	not	rax
	test	r10b, 1
	je	.LBB4_948
# %bb.947:
	mov	dil, byte ptr [rcx + rsi]
	test	dil, dil
	setne	r9b
	neg	r9b
	test	dil, dil
	movzx	r9d, r9b
	mov	edi, 1
	cmovle	edi, r9d
	mov	byte ptr [r8 + rsi], dil
	or	rsi, 1
.LBB4_948:
	add	rax, r10
	je	.LBB4_498
# %bb.949:
	mov	edi, 1
.LBB4_950:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rcx + rsi]
	test	al, al
	setne	dl
	neg	dl
	test	al, al
	movzx	eax, dl
	cmovg	eax, edi
	mov	byte ptr [r8 + rsi], al
	movzx	eax, byte ptr [rcx + rsi + 1]
	test	al, al
	setne	dl
	neg	dl
	test	al, al
	movzx	eax, dl
	cmovg	eax, edi
	mov	byte ptr [r8 + rsi + 1], al
	add	rsi, 2
	cmp	r10, rsi
	jne	.LBB4_950
	jmp	.LBB4_498
.LBB4_211:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.212:
	mov	r10d, r9d
	cmp	r9d, 16
	jb	.LBB4_213
# %bb.389:
	lea	rdx, [rcx + r10]
	cmp	rdx, r8
	jbe	.LBB4_391
# %bb.390:
	lea	rdx, [r8 + 2*r10]
	cmp	rdx, rcx
	jbe	.LBB4_391
.LBB4_213:
	xor	edx, edx
.LBB4_818:
	mov	rsi, rdx
	not	rsi
	test	r10b, 1
	je	.LBB4_820
# %bb.819:
	mov	r9b, byte ptr [rcx + rdx]
	xor	edi, edi
	test	r9b, r9b
	setne	dil
	neg	edi
	test	r9b, r9b
	mov	eax, 1
	cmovle	eax, edi
	mov	word ptr [r8 + 2*rdx], ax
	or	rdx, 1
.LBB4_820:
	add	rsi, r10
	je	.LBB4_498
# %bb.821:
	mov	esi, 1
.LBB4_822:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rcx + rdx]
	xor	edi, edi
	test	al, al
	setne	dil
	neg	edi
	test	al, al
	cmovg	edi, esi
	mov	word ptr [r8 + 2*rdx], di
	movzx	eax, byte ptr [rcx + rdx + 1]
	xor	edi, edi
	test	al, al
	setne	dil
	neg	edi
	test	al, al
	cmovg	edi, esi
	mov	word ptr [r8 + 2*rdx + 2], di
	add	rdx, 2
	cmp	r10, rdx
	jne	.LBB4_822
	jmp	.LBB4_498
.LBB4_214:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.215:
	mov	eax, r9d
	cmp	r9d, 4
	jb	.LBB4_216
# %bb.394:
	lea	rdx, [rcx + 8*rax]
	cmp	rdx, r8
	jbe	.LBB4_396
# %bb.395:
	lea	rdx, [r8 + rax]
	cmp	rdx, rcx
	jbe	.LBB4_396
.LBB4_216:
	xor	edx, edx
.LBB4_955:
	mov	rsi, rdx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB4_957
.LBB4_956:                              # =>This Inner Loop Header: Depth=1
	cmp	qword ptr [rcx + 8*rdx], 0
	setne	byte ptr [r8 + rdx]
	add	rdx, 1
	add	rdi, -1
	jne	.LBB4_956
.LBB4_957:
	cmp	rsi, 3
	jb	.LBB4_498
.LBB4_958:                              # =>This Inner Loop Header: Depth=1
	cmp	qword ptr [rcx + 8*rdx], 0
	setne	byte ptr [r8 + rdx]
	cmp	qword ptr [rcx + 8*rdx + 8], 0
	setne	byte ptr [r8 + rdx + 1]
	cmp	qword ptr [rcx + 8*rdx + 16], 0
	setne	byte ptr [r8 + rdx + 2]
	cmp	qword ptr [rcx + 8*rdx + 24], 0
	setne	byte ptr [r8 + rdx + 3]
	add	rdx, 4
	cmp	rax, rdx
	jne	.LBB4_958
	jmp	.LBB4_498
.LBB4_217:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.218:
	mov	eax, r9d
	cmp	r9d, 4
	jae	.LBB4_399
# %bb.219:
	xor	edx, edx
	jmp	.LBB4_735
.LBB4_220:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.221:
	mov	eax, r9d
	cmp	r9d, 16
	jb	.LBB4_222
# %bb.402:
	lea	rdx, [rcx + 2*rax]
	cmp	rdx, r8
	jbe	.LBB4_404
# %bb.403:
	lea	rdx, [r8 + rax]
	cmp	rdx, rcx
	jbe	.LBB4_404
.LBB4_222:
	xor	edx, edx
.LBB4_963:
	mov	rsi, rdx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB4_965
.LBB4_964:                              # =>This Inner Loop Header: Depth=1
	cmp	word ptr [rcx + 2*rdx], 0
	setne	byte ptr [r8 + rdx]
	add	rdx, 1
	add	rdi, -1
	jne	.LBB4_964
.LBB4_965:
	cmp	rsi, 3
	jb	.LBB4_498
.LBB4_966:                              # =>This Inner Loop Header: Depth=1
	cmp	word ptr [rcx + 2*rdx], 0
	setne	byte ptr [r8 + rdx]
	cmp	word ptr [rcx + 2*rdx + 2], 0
	setne	byte ptr [r8 + rdx + 1]
	cmp	word ptr [rcx + 2*rdx + 4], 0
	setne	byte ptr [r8 + rdx + 2]
	cmp	word ptr [rcx + 2*rdx + 6], 0
	setne	byte ptr [r8 + rdx + 3]
	add	rdx, 4
	cmp	rax, rdx
	jne	.LBB4_966
	jmp	.LBB4_498
.LBB4_223:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.224:
	mov	r10d, r9d
	cmp	r9d, 16
	jb	.LBB4_225
# %bb.407:
	lea	rdx, [rcx + 2*r10]
	cmp	rdx, r8
	jbe	.LBB4_409
# %bb.408:
	lea	rdx, [r8 + 2*r10]
	cmp	rdx, rcx
	jbe	.LBB4_409
.LBB4_225:
	xor	edx, edx
.LBB4_971:
	mov	rsi, rdx
	not	rsi
	add	rsi, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB4_973
.LBB4_972:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	cmp	word ptr [rcx + 2*rdx], 0
	setne	al
	mov	word ptr [r8 + 2*rdx], ax
	add	rdx, 1
	add	rdi, -1
	jne	.LBB4_972
.LBB4_973:
	cmp	rsi, 3
	jb	.LBB4_498
.LBB4_974:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	cmp	word ptr [rcx + 2*rdx], 0
	setne	al
	mov	word ptr [r8 + 2*rdx], ax
	xor	eax, eax
	cmp	word ptr [rcx + 2*rdx + 2], 0
	setne	al
	mov	word ptr [r8 + 2*rdx + 2], ax
	xor	eax, eax
	cmp	word ptr [rcx + 2*rdx + 4], 0
	setne	al
	mov	word ptr [r8 + 2*rdx + 4], ax
	xor	eax, eax
	cmp	word ptr [rcx + 2*rdx + 6], 0
	setne	al
	mov	word ptr [r8 + 2*rdx + 6], ax
	add	rdx, 4
	cmp	r10, rdx
	jne	.LBB4_974
	jmp	.LBB4_498
.LBB4_226:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.227:
	mov	r10d, r9d
	cmp	r9d, 16
	jb	.LBB4_228
# %bb.412:
	lea	rdx, [rcx + 2*r10]
	cmp	rdx, r8
	jbe	.LBB4_414
# %bb.413:
	lea	rdx, [r8 + r10]
	cmp	rdx, rcx
	jbe	.LBB4_414
.LBB4_228:
	xor	esi, esi
.LBB4_979:
	mov	rax, rsi
	not	rax
	test	r10b, 1
	je	.LBB4_981
# %bb.980:
	movzx	edi, word ptr [rcx + 2*rsi]
	test	di, di
	setne	r9b
	neg	r9b
	test	di, di
	movzx	r9d, r9b
	mov	edi, 1
	cmovle	edi, r9d
	mov	byte ptr [r8 + rsi], dil
	or	rsi, 1
.LBB4_981:
	add	rax, r10
	je	.LBB4_498
# %bb.982:
	mov	r9d, 1
.LBB4_983:                              # =>This Inner Loop Header: Depth=1
	movzx	edi, word ptr [rcx + 2*rsi]
	test	di, di
	setne	al
	neg	al
	test	di, di
	movzx	eax, al
	cmovg	eax, r9d
	mov	byte ptr [r8 + rsi], al
	movzx	eax, word ptr [rcx + 2*rsi + 2]
	test	ax, ax
	setne	dl
	neg	dl
	test	ax, ax
	movzx	eax, dl
	cmovg	eax, r9d
	mov	byte ptr [r8 + rsi + 1], al
	add	rsi, 2
	cmp	r10, rsi
	jne	.LBB4_983
	jmp	.LBB4_498
.LBB4_229:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.230:
	mov	r11d, r9d
	cmp	r9d, 16
	jb	.LBB4_231
# %bb.417:
	lea	rdx, [rcx + 2*r11]
	cmp	rdx, r8
	jbe	.LBB4_419
# %bb.418:
	lea	rdx, [r8 + 2*r11]
	cmp	rdx, rcx
	jbe	.LBB4_419
.LBB4_231:
	xor	edx, edx
.LBB4_988:
	mov	rsi, rdx
	not	rsi
	test	r11b, 1
	je	.LBB4_990
# %bb.989:
	movzx	r9d, word ptr [rcx + 2*rdx]
	xor	r10d, r10d
	test	r9w, r9w
	setne	r10b
	neg	r10d
	test	r9w, r9w
	mov	edi, 1
	cmovle	edi, r10d
	mov	word ptr [r8 + 2*rdx], di
	or	rdx, 1
.LBB4_990:
	add	rsi, r11
	je	.LBB4_498
# %bb.991:
	mov	esi, 1
.LBB4_992:                              # =>This Inner Loop Header: Depth=1
	movzx	edi, word ptr [rcx + 2*rdx]
	xor	eax, eax
	test	di, di
	setne	al
	neg	eax
	test	di, di
	cmovg	eax, esi
	mov	word ptr [r8 + 2*rdx], ax
	movzx	eax, word ptr [rcx + 2*rdx + 2]
	xor	edi, edi
	test	ax, ax
	setne	dil
	neg	edi
	test	ax, ax
	cmovg	edi, esi
	mov	word ptr [r8 + 2*rdx + 2], di
	add	rdx, 2
	cmp	r11, rdx
	jne	.LBB4_992
	jmp	.LBB4_498
.LBB4_232:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.233:
	mov	r10d, r9d
	cmp	r9d, 4
	jb	.LBB4_234
# %bb.422:
	lea	rdx, [rcx + 8*r10]
	cmp	rdx, r8
	jbe	.LBB4_424
# %bb.423:
	lea	rdx, [r8 + r10]
	cmp	rdx, rcx
	jbe	.LBB4_424
.LBB4_234:
	xor	esi, esi
.LBB4_997:
	mov	rdx, rsi
	not	rdx
	test	r10b, 1
	je	.LBB4_999
# %bb.998:
	mov	rdi, qword ptr [rcx + 8*rsi]
	test	rdi, rdi
	setne	al
	neg	al
	test	rdi, rdi
	movzx	eax, al
	mov	edi, 1
	cmovle	edi, eax
	mov	byte ptr [r8 + rsi], dil
	or	rsi, 1
.LBB4_999:
	add	rdx, r10
	je	.LBB4_498
# %bb.1000:
	mov	edi, 1
.LBB4_1001:                             # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rcx + 8*rsi]
	test	rax, rax
	setne	dl
	neg	dl
	test	rax, rax
	movzx	eax, dl
	cmovg	eax, edi
	mov	byte ptr [r8 + rsi], al
	mov	rax, qword ptr [rcx + 8*rsi + 8]
	test	rax, rax
	setne	dl
	neg	dl
	test	rax, rax
	movzx	eax, dl
	cmovg	eax, edi
	mov	byte ptr [r8 + rsi + 1], al
	add	rsi, 2
	cmp	r10, rsi
	jne	.LBB4_1001
	jmp	.LBB4_498
.LBB4_235:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.236:
	mov	r10d, r9d
	cmp	r9d, 4
	jae	.LBB4_427
# %bb.237:
	xor	edx, edx
	jmp	.LBB4_779
.LBB4_238:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.239:
	mov	eax, r9d
	cmp	r9d, 32
	jb	.LBB4_240
# %bb.430:
	lea	rdx, [rcx + rax]
	cmp	rdx, r8
	jbe	.LBB4_432
# %bb.431:
	lea	rdx, [r8 + rax]
	cmp	rdx, rcx
	jbe	.LBB4_432
.LBB4_240:
	xor	edx, edx
.LBB4_1006:
	mov	rsi, rdx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB4_1008
.LBB4_1007:                             # =>This Inner Loop Header: Depth=1
	cmp	byte ptr [rcx + rdx], 0
	setne	byte ptr [r8 + rdx]
	add	rdx, 1
	add	rdi, -1
	jne	.LBB4_1007
.LBB4_1008:
	cmp	rsi, 3
	jb	.LBB4_498
.LBB4_1009:                             # =>This Inner Loop Header: Depth=1
	cmp	byte ptr [rcx + rdx], 0
	setne	byte ptr [r8 + rdx]
	cmp	byte ptr [rcx + rdx + 1], 0
	setne	byte ptr [r8 + rdx + 1]
	cmp	byte ptr [rcx + rdx + 2], 0
	setne	byte ptr [r8 + rdx + 2]
	cmp	byte ptr [rcx + rdx + 3], 0
	setne	byte ptr [r8 + rdx + 3]
	add	rdx, 4
	cmp	rax, rdx
	jne	.LBB4_1009
	jmp	.LBB4_498
.LBB4_241:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.242:
	mov	r10d, r9d
	cmp	r9d, 16
	jb	.LBB4_243
# %bb.435:
	lea	rdx, [rcx + r10]
	cmp	rdx, r8
	jbe	.LBB4_437
# %bb.436:
	lea	rdx, [r8 + 2*r10]
	cmp	rdx, rcx
	jbe	.LBB4_437
.LBB4_243:
	xor	edx, edx
.LBB4_827:
	mov	rsi, rdx
	not	rsi
	add	rsi, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB4_829
.LBB4_828:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	cmp	byte ptr [rcx + rdx], 0
	setne	al
	mov	word ptr [r8 + 2*rdx], ax
	add	rdx, 1
	add	rdi, -1
	jne	.LBB4_828
.LBB4_829:
	cmp	rsi, 3
	jb	.LBB4_498
.LBB4_830:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	cmp	byte ptr [rcx + rdx], 0
	setne	al
	mov	word ptr [r8 + 2*rdx], ax
	xor	eax, eax
	cmp	byte ptr [rcx + rdx + 1], 0
	setne	al
	mov	word ptr [r8 + 2*rdx + 2], ax
	xor	eax, eax
	cmp	byte ptr [rcx + rdx + 2], 0
	setne	al
	mov	word ptr [r8 + 2*rdx + 4], ax
	xor	eax, eax
	cmp	byte ptr [rcx + rdx + 3], 0
	setne	al
	mov	word ptr [r8 + 2*rdx + 6], ax
	add	rdx, 4
	cmp	r10, rdx
	jne	.LBB4_830
	jmp	.LBB4_498
.LBB4_244:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.245:
	mov	r10d, r9d
	cmp	r9d, 8
	jb	.LBB4_246
# %bb.440:
	lea	rdx, [rcx + 4*r10]
	cmp	rdx, r8
	jbe	.LBB4_442
# %bb.441:
	lea	rdx, [r8 + r10]
	cmp	rdx, rcx
	jbe	.LBB4_442
.LBB4_246:
	xor	esi, esi
.LBB4_1014:
	mov	rax, rsi
	not	rax
	test	r10b, 1
	je	.LBB4_1016
# %bb.1015:
	mov	edi, dword ptr [rcx + 4*rsi]
	test	edi, edi
	setne	r9b
	neg	r9b
	test	edi, edi
	movzx	r9d, r9b
	mov	edi, 1
	cmovle	edi, r9d
	mov	byte ptr [r8 + rsi], dil
	or	rsi, 1
.LBB4_1016:
	add	rax, r10
	je	.LBB4_498
# %bb.1017:
	mov	r9d, 1
.LBB4_1018:                             # =>This Inner Loop Header: Depth=1
	mov	edi, dword ptr [rcx + 4*rsi]
	test	edi, edi
	setne	al
	neg	al
	test	edi, edi
	movzx	eax, al
	cmovg	eax, r9d
	mov	byte ptr [r8 + rsi], al
	mov	eax, dword ptr [rcx + 4*rsi + 4]
	test	eax, eax
	setne	dl
	neg	dl
	test	eax, eax
	movzx	eax, dl
	cmovg	eax, r9d
	mov	byte ptr [r8 + rsi + 1], al
	add	rsi, 2
	cmp	r10, rsi
	jne	.LBB4_1018
	jmp	.LBB4_498
.LBB4_247:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.248:
	mov	r10d, r9d
	cmp	r9d, 8
	jae	.LBB4_445
# %bb.249:
	xor	edx, edx
	jmp	.LBB4_740
.LBB4_250:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.251:
	mov	eax, r9d
	cmp	r9d, 4
	jae	.LBB4_448
# %bb.252:
	xor	edx, edx
	jmp	.LBB4_785
.LBB4_253:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.254:
	mov	r10d, r9d
	cmp	r9d, 4
	jb	.LBB4_255
# %bb.451:
	lea	rdx, [rcx + r10]
	cmp	rdx, r8
	jbe	.LBB4_453
# %bb.452:
	lea	rdx, [r8 + 8*r10]
	cmp	rdx, rcx
	jbe	.LBB4_453
.LBB4_255:
	xor	edx, edx
.LBB4_835:
	mov	rsi, rdx
	not	rsi
	test	r10b, 1
	je	.LBB4_837
# %bb.836:
	mov	al, byte ptr [rcx + rdx]
	xor	edi, edi
	test	al, al
	setne	dil
	neg	rdi
	test	al, al
	mov	eax, 1
	cmovle	rax, rdi
	mov	qword ptr [r8 + 8*rdx], rax
	or	rdx, 1
.LBB4_837:
	add	rsi, r10
	je	.LBB4_498
# %bb.838:
	mov	esi, 1
.LBB4_839:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rcx + rdx]
	xor	edi, edi
	test	al, al
	setne	dil
	neg	rdi
	test	al, al
	cmovg	rdi, rsi
	mov	qword ptr [r8 + 8*rdx], rdi
	movzx	eax, byte ptr [rcx + rdx + 1]
	xor	edi, edi
	test	al, al
	setne	dil
	neg	rdi
	test	al, al
	cmovg	rdi, rsi
	mov	qword ptr [r8 + 8*rdx + 8], rdi
	add	rdx, 2
	cmp	r10, rdx
	jne	.LBB4_839
	jmp	.LBB4_498
.LBB4_256:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.257:
	mov	r10d, r9d
	cmp	r9d, 4
	jb	.LBB4_258
# %bb.456:
	lea	rdx, [rcx + 8*r10]
	cmp	rdx, r8
	jbe	.LBB4_458
# %bb.457:
	lea	rdx, [r8 + 8*r10]
	cmp	rdx, rcx
	jbe	.LBB4_458
.LBB4_258:
	xor	edx, edx
.LBB4_844:
	mov	rsi, rdx
	not	rsi
	add	rsi, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB4_846
.LBB4_845:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	cmp	qword ptr [rcx + 8*rdx], 0
	setne	al
	mov	qword ptr [r8 + 8*rdx], rax
	add	rdx, 1
	add	rdi, -1
	jne	.LBB4_845
.LBB4_846:
	cmp	rsi, 3
	jb	.LBB4_498
.LBB4_847:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	cmp	qword ptr [rcx + 8*rdx], 0
	setne	al
	mov	qword ptr [r8 + 8*rdx], rax
	xor	eax, eax
	cmp	qword ptr [rcx + 8*rdx + 8], 0
	setne	al
	mov	qword ptr [r8 + 8*rdx + 8], rax
	xor	eax, eax
	cmp	qword ptr [rcx + 8*rdx + 16], 0
	setne	al
	mov	qword ptr [r8 + 8*rdx + 16], rax
	xor	eax, eax
	cmp	qword ptr [rcx + 8*rdx + 24], 0
	setne	al
	mov	qword ptr [r8 + 8*rdx + 24], rax
	add	rdx, 4
	cmp	r10, rdx
	jne	.LBB4_847
	jmp	.LBB4_498
.LBB4_259:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.260:
	mov	eax, r9d
	cmp	r9d, 4
	jae	.LBB4_461
# %bb.261:
	xor	edx, edx
	jmp	.LBB4_790
.LBB4_262:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.263:
	mov	r10d, r9d
	cmp	r9d, 4
	jae	.LBB4_464
# %bb.264:
	xor	edx, edx
	jmp	.LBB4_795
.LBB4_265:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.266:
	mov	r11d, r9d
	cmp	r9d, 4
	jb	.LBB4_267
# %bb.467:
	lea	rdx, [rcx + 8*r11]
	cmp	rdx, r8
	jbe	.LBB4_469
# %bb.468:
	lea	rdx, [r8 + 8*r11]
	cmp	rdx, rcx
	jbe	.LBB4_469
.LBB4_267:
	xor	edx, edx
.LBB4_1023:
	mov	rsi, rdx
	not	rsi
	test	r11b, 1
	je	.LBB4_1025
# %bb.1024:
	mov	r9, qword ptr [rcx + 8*rdx]
	xor	r10d, r10d
	test	r9, r9
	setne	r10b
	neg	r10
	test	r9, r9
	mov	edi, 1
	cmovle	rdi, r10
	mov	qword ptr [r8 + 8*rdx], rdi
	or	rdx, 1
.LBB4_1025:
	add	rsi, r11
	je	.LBB4_498
# %bb.1026:
	mov	esi, 1
.LBB4_1027:                             # =>This Inner Loop Header: Depth=1
	mov	rdi, qword ptr [rcx + 8*rdx]
	xor	eax, eax
	test	rdi, rdi
	setne	al
	neg	rax
	test	rdi, rdi
	cmovg	rax, rsi
	mov	qword ptr [r8 + 8*rdx], rax
	mov	rax, qword ptr [rcx + 8*rdx + 8]
	xor	edi, edi
	test	rax, rax
	setne	dil
	neg	rdi
	test	rax, rax
	cmovg	rdi, rsi
	mov	qword ptr [r8 + 8*rdx + 8], rdi
	add	rdx, 2
	cmp	r11, rdx
	jne	.LBB4_1027
	jmp	.LBB4_498
.LBB4_268:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.269:
	mov	r10d, r9d
	cmp	r9d, 4
	jb	.LBB4_270
# %bb.472:
	lea	rdx, [rcx + r10]
	cmp	rdx, r8
	jbe	.LBB4_474
# %bb.473:
	lea	rdx, [r8 + 8*r10]
	cmp	rdx, rcx
	jbe	.LBB4_474
.LBB4_270:
	xor	edx, edx
.LBB4_852:
	mov	rsi, rdx
	not	rsi
	add	rsi, r10
	mov	rdi, r10
	and	rdi, 3
	je	.LBB4_854
.LBB4_853:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	cmp	byte ptr [rcx + rdx], 0
	setne	al
	mov	qword ptr [r8 + 8*rdx], rax
	add	rdx, 1
	add	rdi, -1
	jne	.LBB4_853
.LBB4_854:
	cmp	rsi, 3
	jb	.LBB4_498
.LBB4_855:                              # =>This Inner Loop Header: Depth=1
	xor	eax, eax
	cmp	byte ptr [rcx + rdx], 0
	setne	al
	mov	qword ptr [r8 + 8*rdx], rax
	xor	eax, eax
	cmp	byte ptr [rcx + rdx + 1], 0
	setne	al
	mov	qword ptr [r8 + 8*rdx + 8], rax
	xor	eax, eax
	cmp	byte ptr [rcx + rdx + 2], 0
	setne	al
	mov	qword ptr [r8 + 8*rdx + 16], rax
	xor	eax, eax
	cmp	byte ptr [rcx + rdx + 3], 0
	setne	al
	mov	qword ptr [r8 + 8*rdx + 24], rax
	add	rdx, 4
	cmp	r10, rdx
	jne	.LBB4_855
	jmp	.LBB4_498
.LBB4_271:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.272:
	mov	r10d, r9d
	cmp	r9d, 4
	jae	.LBB4_477
# %bb.273:
	xor	edx, edx
	jmp	.LBB4_746
.LBB4_274:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.275:
	mov	eax, r9d
	cmp	r9d, 4
	jae	.LBB4_608
# %bb.276:
	xor	edx, edx
	jmp	.LBB4_611
.LBB4_277:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.278:
	mov	eax, r9d
	cmp	r9d, 4
	jae	.LBB4_613
# %bb.279:
	xor	edx, edx
	jmp	.LBB4_616
.LBB4_280:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.281:
	mov	eax, r9d
	cmp	r9d, 8
	jae	.LBB4_618
# %bb.282:
	xor	edx, edx
	jmp	.LBB4_621
.LBB4_283:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.284:
	mov	eax, r9d
	cmp	r9d, 8
	jae	.LBB4_625
# %bb.285:
	xor	edx, edx
	jmp	.LBB4_628
.LBB4_286:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.287:
	mov	eax, r9d
	cmp	r9d, 4
	jae	.LBB4_632
# %bb.288:
	xor	edx, edx
	jmp	.LBB4_635
.LBB4_289:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.290:
	mov	eax, r9d
	cmp	r9d, 4
	jae	.LBB4_637
# %bb.291:
	xor	edx, edx
	jmp	.LBB4_640
.LBB4_292:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.293:
	mov	eax, r9d
	xor	edx, edx
	xorps	xmm0, xmm0
.LBB4_294:                              # =>This Inner Loop Header: Depth=1
	movss	xmm1, dword ptr [rcx + 4*rdx]   # xmm1 = mem[0],zero,zero,zero
	ucomiss	xmm1, xmm1
	jp	.LBB4_296
# %bb.295:                              #   in Loop: Header=BB4_294 Depth=1
	movmskps	esi, xmm1
	and	esi, 1
	neg	esi
	or	esi, 1
	xorps	xmm2, xmm2
	cvtsi2ss	xmm2, esi
	cmpeqss	xmm1, xmm0
	andnps	xmm1, xmm2
.LBB4_296:                              #   in Loop: Header=BB4_294 Depth=1
	cvttss2si	rsi, xmm1
	mov	qword ptr [r8 + 8*rdx], rsi
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_294
	jmp	.LBB4_498
.LBB4_297:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.298:
	mov	eax, r9d
	cmp	r9d, 8
	jb	.LBB4_299
# %bb.642:
	lea	rdx, [rcx + 4*rax]
	cmp	rdx, r8
	jbe	.LBB4_644
# %bb.643:
	lea	rdx, [r8 + 4*rax]
	cmp	rdx, rcx
	jbe	.LBB4_644
.LBB4_299:
	xor	edx, edx
.LBB4_647:
	mov	rsi, rdx
	not	rsi
	test	al, 1
	je	.LBB4_651
# %bb.648:
	movss	xmm0, dword ptr [rcx + 4*rdx]   # xmm0 = mem[0],zero,zero,zero
	ucomiss	xmm0, xmm0
	jp	.LBB4_650
# %bb.649:
	movmskps	edi, xmm0
	and	edi, 1
	neg	edi
	or	edi, 1
	xorps	xmm1, xmm1
	cvtsi2ss	xmm1, edi
	xorps	xmm2, xmm2
	cmpeqss	xmm2, xmm0
	andnps	xmm2, xmm1
	movaps	xmm0, xmm2
.LBB4_650:
	movss	dword ptr [r8 + 4*rdx], xmm0
	or	rdx, 1
.LBB4_651:
	add	rsi, rax
	je	.LBB4_498
# %bb.652:
	xorps	xmm0, xmm0
.LBB4_653:                              # =>This Inner Loop Header: Depth=1
	movss	xmm1, dword ptr [rcx + 4*rdx]   # xmm1 = mem[0],zero,zero,zero
	ucomiss	xmm1, xmm1
	jp	.LBB4_655
# %bb.654:                              #   in Loop: Header=BB4_653 Depth=1
	movmskps	esi, xmm1
	and	esi, 1
	neg	esi
	or	esi, 1
	xorps	xmm2, xmm2
	cvtsi2ss	xmm2, esi
	cmpeqss	xmm1, xmm0
	andnps	xmm1, xmm2
.LBB4_655:                              #   in Loop: Header=BB4_653 Depth=1
	movss	dword ptr [r8 + 4*rdx], xmm1
	movss	xmm1, dword ptr [rcx + 4*rdx + 4] # xmm1 = mem[0],zero,zero,zero
	ucomiss	xmm1, xmm1
	jp	.LBB4_657
# %bb.656:                              #   in Loop: Header=BB4_653 Depth=1
	movmskps	esi, xmm1
	and	esi, 1
	neg	esi
	or	esi, 1
	xorps	xmm2, xmm2
	cvtsi2ss	xmm2, esi
	cmpeqss	xmm1, xmm0
	andnps	xmm1, xmm2
.LBB4_657:                              #   in Loop: Header=BB4_653 Depth=1
	movss	dword ptr [r8 + 4*rdx + 4], xmm1
	add	rdx, 2
	cmp	rax, rdx
	jne	.LBB4_653
	jmp	.LBB4_498
.LBB4_300:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.301:
	mov	eax, r9d
	cmp	r9d, 8
	jae	.LBB4_658
# %bb.302:
	xor	edx, edx
	jmp	.LBB4_868
.LBB4_303:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.304:
	mov	eax, r9d
	cmp	r9d, 8
	jb	.LBB4_305
# %bb.661:
	lea	rdx, [rcx + rax]
	cmp	rdx, r8
	jbe	.LBB4_663
# %bb.662:
	lea	rdx, [r8 + 4*rax]
	cmp	rdx, rcx
	jbe	.LBB4_663
.LBB4_305:
	xor	edx, edx
.LBB4_1032:
	mov	rsi, rdx
	not	rsi
	test	al, 1
	je	.LBB4_1039
# %bb.1033:
	cmp	byte ptr [rcx + rdx], 0
	jne	.LBB4_1035
# %bb.1034:
	pxor	xmm0, xmm0
	jmp	.LBB4_1036
.LBB4_306:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.307:
	mov	edx, r9d
	lea	rsi, [rdx - 1]
	mov	eax, edx
	and	eax, 3
	cmp	rsi, 3
	jae	.LBB4_666
# %bb.308:
	xor	esi, esi
.LBB4_309:
	test	rax, rax
	je	.LBB4_498
# %bb.310:
	lea	rdx, [r8 + 4*rsi]
	lea	rcx, [rcx + 8*rsi]
	xor	esi, esi
	movss	xmm0, dword ptr [rip + .LCPI4_11] # xmm0 = mem[0],zero,zero,zero
	jmp	.LBB4_312
.LBB4_311:                              #   in Loop: Header=BB4_312 Depth=1
	movss	dword ptr [rdx + 4*rsi], xmm1
	add	rsi, 1
	cmp	rax, rsi
	je	.LBB4_498
.LBB4_312:                              # =>This Inner Loop Header: Depth=1
	cmp	qword ptr [rcx + 8*rsi], 0
	movapd	xmm1, xmm0
	jne	.LBB4_311
# %bb.313:                              #   in Loop: Header=BB4_312 Depth=1
	xorpd	xmm1, xmm1
	jmp	.LBB4_311
.LBB4_314:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.315:
	mov	eax, r9d
	cmp	r9d, 8
	jae	.LBB4_676
# %bb.316:
	xor	edx, edx
	jmp	.LBB4_876
.LBB4_317:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.318:
	mov	eax, r9d
	cmp	r9d, 8
	jae	.LBB4_679
# %bb.319:
	xor	edx, edx
	jmp	.LBB4_884
.LBB4_320:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.321:
	mov	edx, r9d
	cmp	r9d, 1
	jne	.LBB4_682
# %bb.322:
	xor	eax, eax
.LBB4_323:
	test	dl, 1
	je	.LBB4_498
# %bb.324:
	cmp	qword ptr [rcx + 8*rax], 0
	jne	.LBB4_804
# %bb.325:
	xorpd	xmm0, xmm0
	jmp	.LBB4_805
.LBB4_326:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.327:
	mov	eax, r9d
	cmp	r9d, 8
	jb	.LBB4_328
# %bb.692:
	lea	rdx, [rcx + rax]
	cmp	rdx, r8
	jbe	.LBB4_694
# %bb.693:
	lea	rdx, [r8 + 4*rax]
	cmp	rdx, rcx
	jbe	.LBB4_694
.LBB4_328:
	xor	edx, edx
.LBB4_1054:
	mov	rsi, rdx
	not	rsi
	add	rsi, rax
	mov	rdi, rax
	and	rdi, 3
	je	.LBB4_1059
# %bb.1055:
	movd	xmm0, dword ptr [rip + .LCPI4_11] # xmm0 = mem[0],zero,zero,zero
	jmp	.LBB4_1057
.LBB4_1056:                             #   in Loop: Header=BB4_1057 Depth=1
	movd	dword ptr [r8 + 4*rdx], xmm1
	add	rdx, 1
	add	rdi, -1
	je	.LBB4_1059
.LBB4_1057:                             # =>This Inner Loop Header: Depth=1
	cmp	byte ptr [rcx + rdx], 0
	movdqa	xmm1, xmm0
	jne	.LBB4_1056
# %bb.1058:                             #   in Loop: Header=BB4_1057 Depth=1
	pxor	xmm1, xmm1
	jmp	.LBB4_1056
.LBB4_329:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.330:
	mov	eax, r9d
	cmp	r9d, 8
	jae	.LBB4_697
# %bb.331:
	xor	edx, edx
	jmp	.LBB4_894
.LBB4_332:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.333:
	mov	eax, r9d
	cmp	r9d, 4
	jb	.LBB4_334
# %bb.700:
	lea	rdx, [rcx + 8*rax]
	cmp	rdx, r8
	jbe	.LBB4_702
# %bb.701:
	lea	rdx, [r8 + rax]
	cmp	rdx, rcx
	jbe	.LBB4_702
.LBB4_334:
	xor	edx, edx
.LBB4_705:
	mov	rsi, rdx
	not	rsi
	test	al, 1
	je	.LBB4_707
# %bb.706:
	movsd	xmm0, qword ptr [rcx + 8*rdx]   # xmm0 = mem[0],zero
	movapd	xmm1, xmmword ptr [rip + .LCPI4_0] # xmm1 = [-0.0E+0,-0.0E+0]
	andpd	xmm1, xmm0
	movsd	xmm2, qword ptr [rip + .LCPI4_2] # xmm2 = mem[0],zero
	orpd	xmm2, xmm1
	xorpd	xmm1, xmm1
	cmpeqsd	xmm1, xmm0
	andnpd	xmm1, xmm2
	movapd	xmm2, xmm0
	cmpunordsd	xmm2, xmm0
	andpd	xmm0, xmm2
	andnpd	xmm2, xmm1
	orpd	xmm2, xmm0
	cvttsd2si	edi, xmm2
	mov	byte ptr [r8 + rdx], dil
	or	rdx, 1
.LBB4_707:
	add	rsi, rax
	je	.LBB4_498
# %bb.708:
	movapd	xmm0, xmmword ptr [rip + .LCPI4_0] # xmm0 = [-0.0E+0,-0.0E+0]
	movsd	xmm1, qword ptr [rip + .LCPI4_2] # xmm1 = mem[0],zero
	xorpd	xmm2, xmm2
.LBB4_709:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm3, qword ptr [rcx + 8*rdx]   # xmm3 = mem[0],zero
	movapd	xmm4, xmm3
	andpd	xmm4, xmm0
	orpd	xmm4, xmm1
	movapd	xmm5, xmm3
	cmpeqsd	xmm5, xmm2
	andnpd	xmm5, xmm4
	movapd	xmm4, xmm3
	cmpunordsd	xmm4, xmm3
	andpd	xmm3, xmm4
	andnpd	xmm4, xmm5
	orpd	xmm4, xmm3
	cvttsd2si	esi, xmm4
	mov	byte ptr [r8 + rdx], sil
	movsd	xmm3, qword ptr [rcx + 8*rdx + 8] # xmm3 = mem[0],zero
	movapd	xmm4, xmm3
	andpd	xmm4, xmm0
	orpd	xmm4, xmm1
	movapd	xmm5, xmm3
	cmpeqsd	xmm5, xmm2
	andnpd	xmm5, xmm4
	movapd	xmm4, xmm3
	cmpunordsd	xmm4, xmm3
	andpd	xmm3, xmm4
	andnpd	xmm4, xmm5
	orpd	xmm4, xmm3
	cvttsd2si	esi, xmm4
	mov	byte ptr [r8 + rdx + 1], sil
	add	rdx, 2
	cmp	rax, rdx
	jne	.LBB4_709
	jmp	.LBB4_498
.LBB4_335:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.336:
	mov	eax, r9d
	cmp	r9d, 8
	jb	.LBB4_337
# %bb.710:
	lea	rdx, [rcx + 4*rax]
	cmp	rdx, r8
	jbe	.LBB4_712
# %bb.711:
	lea	rdx, [r8 + rax]
	cmp	rdx, rcx
	jbe	.LBB4_712
.LBB4_337:
	xor	edx, edx
.LBB4_715:
	pxor	xmm0, xmm0
.LBB4_716:                              # =>This Inner Loop Header: Depth=1
	movss	xmm1, dword ptr [rcx + 4*rdx]   # xmm1 = mem[0],zero,zero,zero
	ucomiss	xmm1, xmm1
	jp	.LBB4_718
# %bb.717:                              #   in Loop: Header=BB4_716 Depth=1
	movmskps	esi, xmm1
	and	esi, 1
	neg	esi
	or	esi, 1
	xorps	xmm2, xmm2
	cvtsi2ss	xmm2, esi
	cmpeqss	xmm1, xmm0
	andnps	xmm1, xmm2
.LBB4_718:                              #   in Loop: Header=BB4_716 Depth=1
	cvttss2si	esi, xmm1
	mov	byte ptr [r8 + rdx], sil
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_716
	jmp	.LBB4_498
.LBB4_338:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.339:
	mov	eax, r9d
	cmp	r9d, 4
	jae	.LBB4_719
# %bb.340:
	xor	edx, edx
	jmp	.LBB4_722
.LBB4_341:
	test	r9d, r9d
	jle	.LBB4_498
# %bb.342:
	mov	eax, r9d
	cmp	r9d, 8
	jae	.LBB4_724
# %bb.343:
	xor	edx, edx
	jmp	.LBB4_727
.LBB4_354:
	mov	edx, eax
	and	edx, -4
	lea	rsi, [rdx - 4]
	mov	r9, rsi
	shr	r9, 2
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_748
# %bb.355:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm0, xmm0
	movdqa	xmm1, xmmword ptr [rip + .LCPI4_5] # xmm1 = <1,1,u,u>
.LBB4_356:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm2, xmmword ptr [rcx + 8*rsi]
	movdqu	xmm3, xmmword ptr [rcx + 8*rsi + 16]
	pcmpeqq	xmm2, xmm0
	pshufd	xmm2, xmm2, 232                 # xmm2 = xmm2[0,2,2,3]
	pandn	xmm2, xmm1
	pcmpeqq	xmm3, xmm0
	pshufd	xmm3, xmm3, 232                 # xmm3 = xmm3[0,2,2,3]
	pandn	xmm3, xmm1
	punpcklqdq	xmm2, xmm3              # xmm2 = xmm2[0],xmm3[0]
	movdqu	xmmword ptr [r8 + 4*rsi], xmm2
	movdqu	xmm2, xmmword ptr [rcx + 8*rsi + 32]
	movdqu	xmm3, xmmword ptr [rcx + 8*rsi + 48]
	pcmpeqq	xmm2, xmm0
	pshufd	xmm2, xmm2, 232                 # xmm2 = xmm2[0,2,2,3]
	pandn	xmm2, xmm1
	pcmpeqq	xmm3, xmm0
	pshufd	xmm3, xmm3, 232                 # xmm3 = xmm3[0,2,2,3]
	pandn	xmm3, xmm1
	punpcklqdq	xmm2, xmm3              # xmm2 = xmm2[0],xmm3[0]
	movdqu	xmmword ptr [r8 + 4*rsi + 16], xmm2
	add	rsi, 8
	add	rdi, 2
	jne	.LBB4_356
	jmp	.LBB4_749
.LBB4_357:
	mov	edx, eax
	and	edx, -8
	lea	rsi, [rdx - 8]
	mov	r9, rsi
	shr	r9, 3
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_753
# %bb.358:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm0, xmm0
	pcmpeqd	xmm1, xmm1
	movdqa	xmm2, xmmword ptr [rip + .LCPI4_6] # xmm2 = [1,1,1,1]
.LBB4_359:                              # =>This Inner Loop Header: Depth=1
	movq	xmm3, qword ptr [rcx + 2*rsi]   # xmm3 = mem[0],zero
	movq	xmm4, qword ptr [rcx + 2*rsi + 8] # xmm4 = mem[0],zero
	pcmpeqw	xmm3, xmm0
	pxor	xmm3, xmm1
	pmovzxwd	xmm3, xmm3                      # xmm3 = xmm3[0],zero,xmm3[1],zero,xmm3[2],zero,xmm3[3],zero
	pand	xmm3, xmm2
	pcmpeqw	xmm4, xmm0
	pxor	xmm4, xmm1
	pmovzxwd	xmm4, xmm4                      # xmm4 = xmm4[0],zero,xmm4[1],zero,xmm4[2],zero,xmm4[3],zero
	pand	xmm4, xmm2
	movdqu	xmmword ptr [r8 + 4*rsi], xmm3
	movdqu	xmmword ptr [r8 + 4*rsi + 16], xmm4
	movq	xmm3, qword ptr [rcx + 2*rsi + 16] # xmm3 = mem[0],zero
	movq	xmm4, qword ptr [rcx + 2*rsi + 24] # xmm4 = mem[0],zero
	pcmpeqw	xmm3, xmm0
	pxor	xmm3, xmm1
	pmovzxwd	xmm3, xmm3                      # xmm3 = xmm3[0],zero,xmm3[1],zero,xmm3[2],zero,xmm3[3],zero
	pand	xmm3, xmm2
	pcmpeqw	xmm4, xmm0
	pxor	xmm4, xmm1
	pmovzxwd	xmm4, xmm4                      # xmm4 = xmm4[0],zero,xmm4[1],zero,xmm4[2],zero,xmm4[3],zero
	pand	xmm4, xmm2
	movdqu	xmmword ptr [r8 + 4*rsi + 32], xmm3
	movdqu	xmmword ptr [r8 + 4*rsi + 48], xmm4
	add	rsi, 16
	add	rdi, 2
	jne	.LBB4_359
	jmp	.LBB4_754
.LBB4_360:
	mov	edx, r10d
	and	edx, -8
	lea	rsi, [rdx - 8]
	mov	r9, rsi
	shr	r9, 3
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_758
# %bb.361:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm2, xmm2
	pcmpeqd	xmm3, xmm3
	movaps	xmm4, xmmword ptr [rip + .LCPI4_6] # xmm4 = [1,1,1,1]
.LBB4_362:                              # =>This Inner Loop Header: Depth=1
	movq	xmm5, qword ptr [rcx + 2*rsi]   # xmm5 = mem[0],zero
	movq	xmm6, qword ptr [rcx + 2*rsi + 8] # xmm6 = mem[0],zero
	movdqa	xmm0, xmm5
	pcmpgtw	xmm0, xmm2
	pmovsxwd	xmm0, xmm0
	movdqa	xmm1, xmm6
	pcmpgtw	xmm1, xmm2
	pmovsxwd	xmm1, xmm1
	pcmpeqw	xmm5, xmm2
	pxor	xmm5, xmm3
	pmovsxwd	xmm5, xmm5
	pcmpeqw	xmm6, xmm2
	pxor	xmm6, xmm3
	pmovsxwd	xmm6, xmm6
	blendvps	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	blendvps	xmm6, xmm4, xmm0
	movups	xmmword ptr [r8 + 4*rsi], xmm5
	movups	xmmword ptr [r8 + 4*rsi + 16], xmm6
	movq	xmm5, qword ptr [rcx + 2*rsi + 16] # xmm5 = mem[0],zero
	movq	xmm6, qword ptr [rcx + 2*rsi + 24] # xmm6 = mem[0],zero
	movdqa	xmm0, xmm5
	pcmpgtw	xmm0, xmm2
	pmovsxwd	xmm0, xmm0
	movdqa	xmm1, xmm6
	pcmpgtw	xmm1, xmm2
	pmovsxwd	xmm1, xmm1
	pcmpeqw	xmm5, xmm2
	pxor	xmm5, xmm3
	pmovsxwd	xmm5, xmm5
	pcmpeqw	xmm6, xmm2
	pxor	xmm6, xmm3
	pmovsxwd	xmm6, xmm6
	blendvps	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	blendvps	xmm6, xmm4, xmm0
	movups	xmmword ptr [r8 + 4*rsi + 32], xmm5
	movups	xmmword ptr [r8 + 4*rsi + 48], xmm6
	add	rsi, 16
	add	rdi, 2
	jne	.LBB4_362
	jmp	.LBB4_759
.LBB4_363:
	mov	edx, r10d
	and	edx, -4
	lea	rsi, [rdx - 4]
	mov	r9, rsi
	shr	r9, 2
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_764
# %bb.364:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm2, xmm2
	pcmpeqd	xmm3, xmm3
	movaps	xmm4, xmmword ptr [rip + .LCPI4_5] # xmm4 = <1,1,u,u>
.LBB4_365:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm5, xmmword ptr [rcx + 8*rsi]
	movdqu	xmm6, xmmword ptr [rcx + 8*rsi + 16]
	movdqa	xmm0, xmm5
	pcmpgtq	xmm0, xmm2
	pshufd	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3]
	movdqa	xmm1, xmm6
	pcmpgtq	xmm1, xmm2
	pshufd	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3]
	pcmpeqq	xmm5, xmm2
	pshufd	xmm5, xmm5, 232                 # xmm5 = xmm5[0,2,2,3]
	pxor	xmm5, xmm3
	pcmpeqq	xmm6, xmm2
	pshufd	xmm6, xmm6, 232                 # xmm6 = xmm6[0,2,2,3]
	pxor	xmm6, xmm3
	blendvps	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	blendvps	xmm6, xmm4, xmm0
	movlhps	xmm5, xmm6                      # xmm5 = xmm5[0],xmm6[0]
	movups	xmmword ptr [r8 + 4*rsi], xmm5
	movdqu	xmm5, xmmword ptr [rcx + 8*rsi + 32]
	movdqu	xmm6, xmmword ptr [rcx + 8*rsi + 48]
	movdqa	xmm0, xmm5
	pcmpgtq	xmm0, xmm2
	pshufd	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3]
	movdqa	xmm1, xmm6
	pcmpgtq	xmm1, xmm2
	pshufd	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3]
	pcmpeqq	xmm5, xmm2
	pshufd	xmm5, xmm5, 232                 # xmm5 = xmm5[0,2,2,3]
	pxor	xmm5, xmm3
	pcmpeqq	xmm6, xmm2
	pshufd	xmm6, xmm6, 232                 # xmm6 = xmm6[0,2,2,3]
	pxor	xmm6, xmm3
	blendvps	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	blendvps	xmm6, xmm4, xmm0
	movlhps	xmm5, xmm6                      # xmm5 = xmm5[0],xmm6[0]
	movups	xmmword ptr [r8 + 4*rsi + 16], xmm5
	add	rsi, 8
	add	rdi, 2
	jne	.LBB4_365
	jmp	.LBB4_765
.LBB4_381:
	mov	edx, eax
	and	edx, -8
	lea	rsi, [rdx - 8]
	mov	r9, rsi
	shr	r9, 3
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_770
# %bb.382:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm0, xmm0
	pcmpeqd	xmm1, xmm1
	movdqa	xmm2, xmmword ptr [rip + .LCPI4_17] # xmm2 = <1,1,1,1,u,u,u,u>
.LBB4_383:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm3, xmmword ptr [rcx + 4*rsi]
	movdqu	xmm4, xmmword ptr [rcx + 4*rsi + 16]
	pcmpeqd	xmm3, xmm0
	pxor	xmm3, xmm1
	packssdw	xmm3, xmm3
	pand	xmm3, xmm2
	pcmpeqd	xmm4, xmm0
	pxor	xmm4, xmm1
	packssdw	xmm4, xmm4
	pand	xmm4, xmm2
	punpcklqdq	xmm3, xmm4              # xmm3 = xmm3[0],xmm4[0]
	movdqu	xmmword ptr [r8 + 2*rsi], xmm3
	movdqu	xmm3, xmmword ptr [rcx + 4*rsi + 32]
	movdqu	xmm4, xmmword ptr [rcx + 4*rsi + 48]
	pcmpeqd	xmm3, xmm0
	pxor	xmm3, xmm1
	packssdw	xmm3, xmm3
	pand	xmm3, xmm2
	pcmpeqd	xmm4, xmm0
	pxor	xmm4, xmm1
	packssdw	xmm4, xmm4
	pand	xmm4, xmm2
	punpcklqdq	xmm3, xmm4              # xmm3 = xmm3[0],xmm4[0]
	movdqu	xmmword ptr [r8 + 2*rsi + 16], xmm3
	add	rsi, 16
	add	rdi, 2
	jne	.LBB4_383
	jmp	.LBB4_771
.LBB4_399:
	mov	edx, eax
	and	edx, -4
	lea	rsi, [rdx - 4]
	mov	r9, rsi
	shr	r9, 2
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_731
# %bb.400:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm0, xmm0
	pcmpeqd	xmm1, xmm1
	movdqa	xmm2, xmmword ptr [rip + .LCPI4_14] # xmm2 = <1,1,u,u,u,u,u,u>
.LBB4_401:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm3, xmmword ptr [rcx + 8*rsi]
	movdqu	xmm4, xmmword ptr [rcx + 8*rsi + 16]
	pcmpeqq	xmm3, xmm0
	pxor	xmm3, xmm1
	packssdw	xmm3, xmm3
	packssdw	xmm3, xmm3
	pand	xmm3, xmm2
	pcmpeqq	xmm4, xmm0
	pxor	xmm4, xmm1
	packssdw	xmm4, xmm4
	packssdw	xmm4, xmm4
	pand	xmm4, xmm2
	movd	dword ptr [r8 + 2*rsi], xmm3
	movd	dword ptr [r8 + 2*rsi + 4], xmm4
	movdqu	xmm3, xmmword ptr [rcx + 8*rsi + 32]
	movdqu	xmm4, xmmword ptr [rcx + 8*rsi + 48]
	pcmpeqq	xmm3, xmm0
	pxor	xmm3, xmm1
	packssdw	xmm3, xmm3
	packssdw	xmm3, xmm3
	pand	xmm3, xmm2
	pcmpeqq	xmm4, xmm0
	pxor	xmm4, xmm1
	packssdw	xmm4, xmm4
	packssdw	xmm4, xmm4
	pand	xmm4, xmm2
	movd	dword ptr [r8 + 2*rsi + 8], xmm3
	movd	dword ptr [r8 + 2*rsi + 12], xmm4
	add	rsi, 8
	add	rdi, 2
	jne	.LBB4_401
	jmp	.LBB4_732
.LBB4_427:
	mov	edx, r10d
	and	edx, -4
	lea	rsi, [rdx - 4]
	mov	r9, rsi
	shr	r9, 2
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_775
# %bb.428:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm2, xmm2
	pcmpeqd	xmm3, xmm3
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_14] # xmm4 = <1,1,u,u,u,u,u,u>
.LBB4_429:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm5, xmmword ptr [rcx + 8*rsi]
	movdqu	xmm6, xmmword ptr [rcx + 8*rsi + 16]
	movdqa	xmm0, xmm5
	pcmpgtq	xmm0, xmm2
	packssdw	xmm0, xmm0
	packssdw	xmm0, xmm0
	movdqa	xmm1, xmm6
	pcmpgtq	xmm1, xmm2
	packssdw	xmm1, xmm1
	packssdw	xmm1, xmm1
	pcmpeqq	xmm5, xmm2
	pxor	xmm5, xmm3
	packssdw	xmm5, xmm5
	packssdw	xmm5, xmm5
	pcmpeqq	xmm6, xmm2
	pxor	xmm6, xmm3
	packssdw	xmm6, xmm6
	packssdw	xmm6, xmm6
	pblendvb	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	pblendvb	xmm6, xmm4, xmm0
	movd	dword ptr [r8 + 2*rsi], xmm5
	movd	dword ptr [r8 + 2*rsi + 4], xmm6
	movdqu	xmm5, xmmword ptr [rcx + 8*rsi + 32]
	movdqu	xmm6, xmmword ptr [rcx + 8*rsi + 48]
	movdqa	xmm0, xmm5
	pcmpgtq	xmm0, xmm2
	packssdw	xmm0, xmm0
	packssdw	xmm0, xmm0
	movdqa	xmm1, xmm6
	pcmpgtq	xmm1, xmm2
	packssdw	xmm1, xmm1
	packssdw	xmm1, xmm1
	pcmpeqq	xmm5, xmm2
	pxor	xmm5, xmm3
	packssdw	xmm5, xmm5
	packssdw	xmm5, xmm5
	pcmpeqq	xmm6, xmm2
	pxor	xmm6, xmm3
	packssdw	xmm6, xmm6
	packssdw	xmm6, xmm6
	pblendvb	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	pblendvb	xmm6, xmm4, xmm0
	movd	dword ptr [r8 + 2*rsi + 8], xmm5
	movd	dword ptr [r8 + 2*rsi + 12], xmm6
	add	rsi, 8
	add	rdi, 2
	jne	.LBB4_429
	jmp	.LBB4_776
.LBB4_445:
	mov	edx, r10d
	and	edx, -8
	lea	rsi, [rdx - 8]
	mov	r9, rsi
	shr	r9, 3
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_736
# %bb.446:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm2, xmm2
	pcmpeqd	xmm3, xmm3
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_17] # xmm4 = <1,1,1,1,u,u,u,u>
.LBB4_447:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm5, xmmword ptr [rcx + 4*rsi]
	movdqu	xmm6, xmmword ptr [rcx + 4*rsi + 16]
	movdqa	xmm0, xmm5
	pcmpgtd	xmm0, xmm2
	packssdw	xmm0, xmm0
	movdqa	xmm1, xmm6
	pcmpgtd	xmm1, xmm2
	packssdw	xmm1, xmm1
	pcmpeqd	xmm5, xmm2
	pxor	xmm5, xmm3
	packssdw	xmm5, xmm5
	pcmpeqd	xmm6, xmm2
	pxor	xmm6, xmm3
	packssdw	xmm6, xmm6
	pblendvb	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	pblendvb	xmm6, xmm4, xmm0
	punpcklqdq	xmm5, xmm6              # xmm5 = xmm5[0],xmm6[0]
	movdqu	xmmword ptr [r8 + 2*rsi], xmm5
	movdqu	xmm5, xmmword ptr [rcx + 4*rsi + 32]
	movdqu	xmm6, xmmword ptr [rcx + 4*rsi + 48]
	movdqa	xmm0, xmm5
	pcmpgtd	xmm0, xmm2
	packssdw	xmm0, xmm0
	movdqa	xmm1, xmm6
	pcmpgtd	xmm1, xmm2
	packssdw	xmm1, xmm1
	pcmpeqd	xmm5, xmm2
	pxor	xmm5, xmm3
	packssdw	xmm5, xmm5
	pcmpeqd	xmm6, xmm2
	pxor	xmm6, xmm3
	packssdw	xmm6, xmm6
	pblendvb	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	pblendvb	xmm6, xmm4, xmm0
	punpcklqdq	xmm5, xmm6              # xmm5 = xmm5[0],xmm6[0]
	movdqu	xmmword ptr [r8 + 2*rsi + 16], xmm5
	add	rsi, 16
	add	rdi, 2
	jne	.LBB4_447
	jmp	.LBB4_737
.LBB4_448:
	mov	edx, eax
	and	edx, -4
	lea	rsi, [rdx - 4]
	mov	r9, rsi
	shr	r9, 2
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_781
# %bb.449:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm0, xmm0
	pcmpeqd	xmm1, xmm1
	movdqa	xmm2, xmmword ptr [rip + .LCPI4_13] # xmm2 = [1,1]
.LBB4_450:                              # =>This Inner Loop Header: Depth=1
	movq	xmm3, qword ptr [rcx + 4*rsi]   # xmm3 = mem[0],zero
	movq	xmm4, qword ptr [rcx + 4*rsi + 8] # xmm4 = mem[0],zero
	pcmpeqd	xmm3, xmm0
	pxor	xmm3, xmm1
	pmovzxdq	xmm3, xmm3                      # xmm3 = xmm3[0],zero,xmm3[1],zero
	pand	xmm3, xmm2
	pcmpeqd	xmm4, xmm0
	pxor	xmm4, xmm1
	pmovzxdq	xmm4, xmm4                      # xmm4 = xmm4[0],zero,xmm4[1],zero
	pand	xmm4, xmm2
	movdqu	xmmword ptr [r8 + 8*rsi], xmm3
	movdqu	xmmword ptr [r8 + 8*rsi + 16], xmm4
	movq	xmm3, qword ptr [rcx + 4*rsi + 16] # xmm3 = mem[0],zero
	movq	xmm4, qword ptr [rcx + 4*rsi + 24] # xmm4 = mem[0],zero
	pcmpeqd	xmm3, xmm0
	pxor	xmm3, xmm1
	pmovzxdq	xmm3, xmm3                      # xmm3 = xmm3[0],zero,xmm3[1],zero
	pand	xmm3, xmm2
	pcmpeqd	xmm4, xmm0
	pxor	xmm4, xmm1
	pmovzxdq	xmm4, xmm4                      # xmm4 = xmm4[0],zero,xmm4[1],zero
	pand	xmm4, xmm2
	movdqu	xmmword ptr [r8 + 8*rsi + 32], xmm3
	movdqu	xmmword ptr [r8 + 8*rsi + 48], xmm4
	add	rsi, 8
	add	rdi, 2
	jne	.LBB4_450
	jmp	.LBB4_782
.LBB4_461:
	mov	edx, eax
	and	edx, -4
	lea	rsi, [rdx - 4]
	mov	r9, rsi
	shr	r9, 2
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_786
# %bb.462:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm0, xmm0
	pcmpeqd	xmm1, xmm1
	movdqa	xmm2, xmmword ptr [rip + .LCPI4_13] # xmm2 = [1,1]
.LBB4_463:                              # =>This Inner Loop Header: Depth=1
	movd	xmm3, dword ptr [rcx + 2*rsi]   # xmm3 = mem[0],zero,zero,zero
	movd	xmm4, dword ptr [rcx + 2*rsi + 4] # xmm4 = mem[0],zero,zero,zero
	pcmpeqw	xmm3, xmm0
	pxor	xmm3, xmm1
	pmovzxwq	xmm3, xmm3                      # xmm3 = xmm3[0],zero,zero,zero,xmm3[1],zero,zero,zero
	pand	xmm3, xmm2
	pcmpeqw	xmm4, xmm0
	pxor	xmm4, xmm1
	pmovzxwq	xmm4, xmm4                      # xmm4 = xmm4[0],zero,zero,zero,xmm4[1],zero,zero,zero
	pand	xmm4, xmm2
	movdqu	xmmword ptr [r8 + 8*rsi], xmm3
	movdqu	xmmword ptr [r8 + 8*rsi + 16], xmm4
	movd	xmm3, dword ptr [rcx + 2*rsi + 8] # xmm3 = mem[0],zero,zero,zero
	movd	xmm4, dword ptr [rcx + 2*rsi + 12] # xmm4 = mem[0],zero,zero,zero
	pcmpeqw	xmm3, xmm0
	pxor	xmm3, xmm1
	pmovzxwq	xmm3, xmm3                      # xmm3 = xmm3[0],zero,zero,zero,xmm3[1],zero,zero,zero
	pand	xmm3, xmm2
	pcmpeqw	xmm4, xmm0
	pxor	xmm4, xmm1
	pmovzxwq	xmm4, xmm4                      # xmm4 = xmm4[0],zero,zero,zero,xmm4[1],zero,zero,zero
	pand	xmm4, xmm2
	movdqu	xmmword ptr [r8 + 8*rsi + 32], xmm3
	movdqu	xmmword ptr [r8 + 8*rsi + 48], xmm4
	add	rsi, 8
	add	rdi, 2
	jne	.LBB4_463
	jmp	.LBB4_787
.LBB4_464:
	mov	edx, r10d
	and	edx, -4
	lea	rsi, [rdx - 4]
	mov	r9, rsi
	shr	r9, 2
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_791
# %bb.465:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm2, xmm2
	pcmpeqd	xmm3, xmm3
	movapd	xmm4, xmmword ptr [rip + .LCPI4_13] # xmm4 = [1,1]
.LBB4_466:                              # =>This Inner Loop Header: Depth=1
	movd	xmm5, dword ptr [rcx + 2*rsi]   # xmm5 = mem[0],zero,zero,zero
	movd	xmm6, dword ptr [rcx + 2*rsi + 4] # xmm6 = mem[0],zero,zero,zero
	movdqa	xmm0, xmm5
	pcmpgtw	xmm0, xmm2
	pmovsxwq	xmm0, xmm0
	movdqa	xmm1, xmm6
	pcmpgtw	xmm1, xmm2
	pmovsxwq	xmm1, xmm1
	pcmpeqw	xmm5, xmm2
	pxor	xmm5, xmm3
	pmovsxwq	xmm5, xmm5
	pcmpeqw	xmm6, xmm2
	pxor	xmm6, xmm3
	pmovsxwq	xmm6, xmm6
	blendvpd	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	blendvpd	xmm6, xmm4, xmm0
	movupd	xmmword ptr [r8 + 8*rsi], xmm5
	movupd	xmmword ptr [r8 + 8*rsi + 16], xmm6
	movd	xmm5, dword ptr [rcx + 2*rsi + 8] # xmm5 = mem[0],zero,zero,zero
	movd	xmm6, dword ptr [rcx + 2*rsi + 12] # xmm6 = mem[0],zero,zero,zero
	movdqa	xmm0, xmm5
	pcmpgtw	xmm0, xmm2
	pmovsxwq	xmm0, xmm0
	movdqa	xmm1, xmm6
	pcmpgtw	xmm1, xmm2
	pmovsxwq	xmm1, xmm1
	pcmpeqw	xmm5, xmm2
	pxor	xmm5, xmm3
	pmovsxwq	xmm5, xmm5
	pcmpeqw	xmm6, xmm2
	pxor	xmm6, xmm3
	pmovsxwq	xmm6, xmm6
	blendvpd	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	blendvpd	xmm6, xmm4, xmm0
	movupd	xmmword ptr [r8 + 8*rsi + 32], xmm5
	movupd	xmmword ptr [r8 + 8*rsi + 48], xmm6
	add	rsi, 8
	add	rdi, 2
	jne	.LBB4_466
	jmp	.LBB4_792
.LBB4_477:
	mov	edx, r10d
	and	edx, -4
	lea	rsi, [rdx - 4]
	mov	r9, rsi
	shr	r9, 2
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_742
# %bb.478:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm2, xmm2
	pcmpeqd	xmm3, xmm3
	movapd	xmm4, xmmword ptr [rip + .LCPI4_13] # xmm4 = [1,1]
.LBB4_479:                              # =>This Inner Loop Header: Depth=1
	movq	xmm5, qword ptr [rcx + 4*rsi]   # xmm5 = mem[0],zero
	movq	xmm6, qword ptr [rcx + 4*rsi + 8] # xmm6 = mem[0],zero
	movdqa	xmm0, xmm5
	pcmpgtd	xmm0, xmm2
	pmovsxdq	xmm0, xmm0
	movdqa	xmm1, xmm6
	pcmpgtd	xmm1, xmm2
	pmovsxdq	xmm1, xmm1
	pcmpeqd	xmm5, xmm2
	pxor	xmm5, xmm3
	pmovsxdq	xmm5, xmm5
	pcmpeqd	xmm6, xmm2
	pxor	xmm6, xmm3
	pmovsxdq	xmm6, xmm6
	blendvpd	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	blendvpd	xmm6, xmm4, xmm0
	movupd	xmmword ptr [r8 + 8*rsi], xmm5
	movupd	xmmword ptr [r8 + 8*rsi + 16], xmm6
	movq	xmm5, qword ptr [rcx + 4*rsi + 16] # xmm5 = mem[0],zero
	movq	xmm6, qword ptr [rcx + 4*rsi + 24] # xmm6 = mem[0],zero
	movdqa	xmm0, xmm5
	pcmpgtd	xmm0, xmm2
	pmovsxdq	xmm0, xmm0
	movdqa	xmm1, xmm6
	pcmpgtd	xmm1, xmm2
	pmovsxdq	xmm1, xmm1
	pcmpeqd	xmm5, xmm2
	pxor	xmm5, xmm3
	pmovsxdq	xmm5, xmm5
	pcmpeqd	xmm6, xmm2
	pxor	xmm6, xmm3
	pmovsxdq	xmm6, xmm6
	blendvpd	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	blendvpd	xmm6, xmm4, xmm0
	movupd	xmmword ptr [r8 + 8*rsi + 32], xmm5
	movupd	xmmword ptr [r8 + 8*rsi + 48], xmm6
	add	rsi, 8
	add	rdi, 2
	jne	.LBB4_479
	jmp	.LBB4_743
.LBB4_1059:
	cmp	rsi, 3
	jb	.LBB4_498
# %bb.1060:
	movd	xmm0, dword ptr [rip + .LCPI4_11] # xmm0 = mem[0],zero,zero,zero
	jmp	.LBB4_1062
.LBB4_1061:                             #   in Loop: Header=BB4_1062 Depth=1
	movd	dword ptr [r8 + 4*rdx + 12], xmm1
	add	rdx, 4
	cmp	rax, rdx
	je	.LBB4_498
.LBB4_1062:                             # =>This Inner Loop Header: Depth=1
	cmp	byte ptr [rcx + rdx], 0
	movdqa	xmm1, xmm0
	jne	.LBB4_1063
# %bb.1066:                             #   in Loop: Header=BB4_1062 Depth=1
	pxor	xmm1, xmm1
	movd	dword ptr [r8 + 4*rdx], xmm1
	cmp	byte ptr [rcx + rdx + 1], 0
	movdqa	xmm1, xmm0
	je	.LBB4_1067
.LBB4_1064:                             #   in Loop: Header=BB4_1062 Depth=1
	movd	dword ptr [r8 + 4*rdx + 4], xmm1
	cmp	byte ptr [rcx + rdx + 2], 0
	movdqa	xmm1, xmm0
	jne	.LBB4_1065
.LBB4_1068:                             #   in Loop: Header=BB4_1062 Depth=1
	pxor	xmm1, xmm1
	movd	dword ptr [r8 + 4*rdx + 8], xmm1
	cmp	byte ptr [rcx + rdx + 3], 0
	movdqa	xmm1, xmm0
	jne	.LBB4_1061
	jmp	.LBB4_1069
.LBB4_1063:                             #   in Loop: Header=BB4_1062 Depth=1
	movd	dword ptr [r8 + 4*rdx], xmm1
	cmp	byte ptr [rcx + rdx + 1], 0
	movdqa	xmm1, xmm0
	jne	.LBB4_1064
.LBB4_1067:                             #   in Loop: Header=BB4_1062 Depth=1
	pxor	xmm1, xmm1
	movd	dword ptr [r8 + 4*rdx + 4], xmm1
	cmp	byte ptr [rcx + rdx + 2], 0
	movdqa	xmm1, xmm0
	je	.LBB4_1068
.LBB4_1065:                             #   in Loop: Header=BB4_1062 Depth=1
	movd	dword ptr [r8 + 4*rdx + 8], xmm1
	cmp	byte ptr [rcx + rdx + 3], 0
	movdqa	xmm1, xmm0
	jne	.LBB4_1061
.LBB4_1069:                             #   in Loop: Header=BB4_1062 Depth=1
	pxor	xmm1, xmm1
	jmp	.LBB4_1061
.LBB4_346:
	mov	edx, r10d
	and	edx, -8
	lea	rsi, [rdx - 8]
	mov	r9, rsi
	shr	r9, 3
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_900
# %bb.347:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm0, xmm0
	movdqa	xmm1, xmmword ptr [rip + .LCPI4_6] # xmm1 = [1,1,1,1]
.LBB4_348:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm2, xmmword ptr [rcx + 4*rsi]
	movdqu	xmm3, xmmword ptr [rcx + 4*rsi + 16]
	pcmpeqd	xmm2, xmm0
	pandn	xmm2, xmm1
	pcmpeqd	xmm3, xmm0
	pandn	xmm3, xmm1
	movdqu	xmmword ptr [r8 + 4*rsi], xmm2
	movdqu	xmmword ptr [r8 + 4*rsi + 16], xmm3
	movdqu	xmm2, xmmword ptr [rcx + 4*rsi + 32]
	movdqu	xmm3, xmmword ptr [rcx + 4*rsi + 48]
	pcmpeqd	xmm2, xmm0
	pandn	xmm2, xmm1
	pcmpeqd	xmm3, xmm0
	pandn	xmm3, xmm1
	movdqu	xmmword ptr [r8 + 4*rsi + 32], xmm2
	movdqu	xmmword ptr [r8 + 4*rsi + 48], xmm3
	add	rsi, 16
	add	rdi, 2
	jne	.LBB4_348
	jmp	.LBB4_901
.LBB4_480:
	mov	edx, r10d
	and	edx, -4
	xor	esi, esi
	xorpd	xmm2, xmm2
	movapd	xmm8, xmmword ptr [rip + .LCPI4_0] # xmm8 = [-0.0E+0,-0.0E+0]
	movapd	xmm9, xmmword ptr [rip + .LCPI4_1] # xmm9 = [1.0E+0,1.0E+0]
.LBB4_481:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm4, xmmword ptr [rcx + 8*rsi]
	movupd	xmm1, xmmword ptr [rcx + 8*rsi + 16]
	movapd	xmm0, xmm4
	cmpunordpd	xmm0, xmm2
	movapd	xmm3, xmm1
	cmpunordpd	xmm3, xmm2
	movapd	xmm7, xmm4
	andpd	xmm7, xmm8
	orpd	xmm7, xmm9
	movapd	xmm6, xmm1
	andpd	xmm6, xmm8
	orpd	xmm6, xmm9
	movapd	xmm5, xmm4
	cmpneqpd	xmm5, xmm2
	andpd	xmm5, xmm7
	movapd	xmm7, xmm1
	cmpneqpd	xmm7, xmm2
	andpd	xmm7, xmm6
	blendvpd	xmm5, xmm4, xmm0
	movapd	xmm0, xmm3
	blendvpd	xmm7, xmm1, xmm0
	cvttsd2si	rdi, xmm5
	unpckhpd	xmm5, xmm5                      # xmm5 = xmm5[1,1]
	cvttsd2si	rax, xmm5
	movd	xmm0, edi
	pinsrd	xmm0, eax, 1
	cvttsd2si	rax, xmm7
	unpckhpd	xmm7, xmm7                      # xmm7 = xmm7[1,1]
	cvttsd2si	rdi, xmm7
	movd	xmm1, eax
	pinsrd	xmm1, edi, 1
	punpcklqdq	xmm0, xmm1              # xmm0 = xmm0[0],xmm1[0]
	movdqu	xmmword ptr [r8 + 4*rsi], xmm0
	add	rsi, 4
	cmp	rdx, rsi
	jne	.LBB4_481
# %bb.482:
	cmp	rdx, r10
	je	.LBB4_498
.LBB4_483:
	movapd	xmm0, xmmword ptr [rip + .LCPI4_0] # xmm0 = [-0.0E+0,-0.0E+0]
	movsd	xmm1, qword ptr [rip + .LCPI4_2] # xmm1 = mem[0],zero
	xorpd	xmm2, xmm2
.LBB4_484:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm3, qword ptr [rcx + 8*rdx]   # xmm3 = mem[0],zero
	movapd	xmm4, xmm3
	andpd	xmm4, xmm0
	orpd	xmm4, xmm1
	movapd	xmm5, xmm3
	cmpeqsd	xmm5, xmm2
	andnpd	xmm5, xmm4
	movapd	xmm4, xmm3
	cmpunordsd	xmm4, xmm3
	andpd	xmm3, xmm4
	andnpd	xmm4, xmm5
	orpd	xmm4, xmm3
	cvttsd2si	rax, xmm4
	mov	dword ptr [r8 + 4*rdx], eax
	add	rdx, 1
	cmp	r10, rdx
	jne	.LBB4_484
	jmp	.LBB4_498
.LBB4_351:
	mov	edx, r10d
	and	edx, -8
	lea	rsi, [rdx - 8]
	mov	r9, rsi
	shr	r9, 3
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_908
# %bb.352:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm2, xmm2
	pcmpeqd	xmm3, xmm3
	movaps	xmm4, xmmword ptr [rip + .LCPI4_6] # xmm4 = [1,1,1,1]
.LBB4_353:                              # =>This Inner Loop Header: Depth=1
	movd	xmm5, dword ptr [rcx + rsi]     # xmm5 = mem[0],zero,zero,zero
	movd	xmm6, dword ptr [rcx + rsi + 4] # xmm6 = mem[0],zero,zero,zero
	movdqa	xmm0, xmm5
	pcmpgtb	xmm0, xmm2
	pmovsxbd	xmm0, xmm0
	movdqa	xmm1, xmm6
	pcmpgtb	xmm1, xmm2
	pmovsxbd	xmm1, xmm1
	pcmpeqb	xmm5, xmm2
	pxor	xmm5, xmm3
	pmovsxbd	xmm5, xmm5
	pcmpeqb	xmm6, xmm2
	pxor	xmm6, xmm3
	pmovsxbd	xmm6, xmm6
	blendvps	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	blendvps	xmm6, xmm4, xmm0
	movups	xmmword ptr [r8 + 4*rsi], xmm5
	movups	xmmword ptr [r8 + 4*rsi + 16], xmm6
	movd	xmm5, dword ptr [rcx + rsi + 8] # xmm5 = mem[0],zero,zero,zero
	movd	xmm6, dword ptr [rcx + rsi + 12] # xmm6 = mem[0],zero,zero,zero
	movdqa	xmm0, xmm5
	pcmpgtb	xmm0, xmm2
	pmovsxbd	xmm0, xmm0
	movdqa	xmm1, xmm6
	pcmpgtb	xmm1, xmm2
	pmovsxbd	xmm1, xmm1
	pcmpeqb	xmm5, xmm2
	pxor	xmm5, xmm3
	pmovsxbd	xmm5, xmm5
	pcmpeqb	xmm6, xmm2
	pxor	xmm6, xmm3
	pmovsxbd	xmm6, xmm6
	blendvps	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	blendvps	xmm6, xmm4, xmm0
	movups	xmmword ptr [r8 + 4*rsi + 32], xmm5
	movups	xmmword ptr [r8 + 4*rsi + 48], xmm6
	add	rsi, 16
	add	rdi, 2
	jne	.LBB4_353
	jmp	.LBB4_909
.LBB4_485:
	mov	edx, eax
	and	edx, -4
	lea	rsi, [rdx - 4]
	mov	r9, rsi
	shr	r9, 2
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_856
# %bb.486:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	xorps	xmm1, xmm1
	movdqa	xmm2, xmmword ptr [rip + .LCPI4_6] # xmm2 = [1,1,1,1]
	movaps	xmm3, xmmword ptr [rip + .LCPI4_8] # xmm3 = [2.14748365E+9,2.14748365E+9,2.14748365E+9,2.14748365E+9]
	movaps	xmm4, xmmword ptr [rip + .LCPI4_9] # xmm4 = [2147483648,2147483648,2147483648,2147483648]
.LBB4_487:                              # =>This Inner Loop Header: Depth=1
	movups	xmm5, xmmword ptr [rcx + 4*rsi]
	movaps	xmm0, xmm5
	cmpordps	xmm0, xmm1
	movaps	xmm6, xmm5
	psrad	xmm6, 31
	por	xmm6, xmm2
	cvtdq2ps	xmm6, xmm6
	movaps	xmm7, xmm5
	cmpneqps	xmm7, xmm1
	andps	xmm7, xmm6
	blendvps	xmm5, xmm7, xmm0
	movaps	xmm0, xmm5
	cmpltps	xmm0, xmm3
	cvttps2dq	xmm6, xmm5
	subps	xmm5, xmm3
	cvttps2dq	xmm5, xmm5
	xorps	xmm5, xmm4
	blendvps	xmm5, xmm6, xmm0
	movups	xmmword ptr [r8 + 4*rsi], xmm5
	movups	xmm5, xmmword ptr [rcx + 4*rsi + 16]
	movaps	xmm0, xmm5
	cmpordps	xmm0, xmm1
	movaps	xmm6, xmm5
	psrad	xmm6, 31
	por	xmm6, xmm2
	cvtdq2ps	xmm6, xmm6
	movaps	xmm7, xmm5
	cmpneqps	xmm7, xmm1
	andps	xmm7, xmm6
	blendvps	xmm5, xmm7, xmm0
	movaps	xmm0, xmm5
	cmpltps	xmm0, xmm3
	cvttps2dq	xmm6, xmm5
	subps	xmm5, xmm3
	cvttps2dq	xmm5, xmm5
	xorps	xmm5, xmm4
	blendvps	xmm5, xmm6, xmm0
	movups	xmmword ptr [r8 + 4*rsi + 16], xmm5
	add	rsi, 8
	add	rdi, 2
	jne	.LBB4_487
	jmp	.LBB4_857
.LBB4_368:
	mov	edx, r10d
	and	edx, -8
	lea	rsi, [rdx - 8]
	mov	r9, rsi
	shr	r9, 3
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_917
# %bb.369:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm0, xmm0
	pcmpeqd	xmm1, xmm1
	movdqa	xmm2, xmmword ptr [rip + .LCPI4_6] # xmm2 = [1,1,1,1]
.LBB4_370:                              # =>This Inner Loop Header: Depth=1
	movd	xmm3, dword ptr [rcx + rsi]     # xmm3 = mem[0],zero,zero,zero
	movd	xmm4, dword ptr [rcx + rsi + 4] # xmm4 = mem[0],zero,zero,zero
	pcmpeqb	xmm3, xmm0
	pxor	xmm3, xmm1
	pmovzxbd	xmm3, xmm3                      # xmm3 = xmm3[0],zero,zero,zero,xmm3[1],zero,zero,zero,xmm3[2],zero,zero,zero,xmm3[3],zero,zero,zero
	pand	xmm3, xmm2
	pcmpeqb	xmm4, xmm0
	pxor	xmm4, xmm1
	pmovzxbd	xmm4, xmm4                      # xmm4 = xmm4[0],zero,zero,zero,xmm4[1],zero,zero,zero,xmm4[2],zero,zero,zero,xmm4[3],zero,zero,zero
	pand	xmm4, xmm2
	movdqu	xmmword ptr [r8 + 4*rsi], xmm3
	movdqu	xmmword ptr [r8 + 4*rsi + 16], xmm4
	movd	xmm3, dword ptr [rcx + rsi + 8] # xmm3 = mem[0],zero,zero,zero
	movd	xmm4, dword ptr [rcx + rsi + 12] # xmm4 = mem[0],zero,zero,zero
	pcmpeqb	xmm3, xmm0
	pxor	xmm3, xmm1
	pmovzxbd	xmm3, xmm3                      # xmm3 = xmm3[0],zero,zero,zero,xmm3[1],zero,zero,zero,xmm3[2],zero,zero,zero,xmm3[3],zero,zero,zero
	pand	xmm3, xmm2
	pcmpeqb	xmm4, xmm0
	pxor	xmm4, xmm1
	pmovzxbd	xmm4, xmm4                      # xmm4 = xmm4[0],zero,zero,zero,xmm4[1],zero,zero,zero,xmm4[2],zero,zero,zero,xmm4[3],zero,zero,zero
	pand	xmm4, xmm2
	movdqu	xmmword ptr [r8 + 4*rsi + 32], xmm3
	movdqu	xmmword ptr [r8 + 4*rsi + 48], xmm4
	add	rsi, 16
	add	rdi, 2
	jne	.LBB4_370
	jmp	.LBB4_918
.LBB4_373:
	mov	edx, r11d
	and	edx, -8
	lea	rsi, [rdx - 8]
	mov	r9, rsi
	shr	r9, 3
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_925
# %bb.374:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm2, xmm2
	pcmpeqd	xmm3, xmm3
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_6] # xmm4 = [1,1,1,1]
.LBB4_375:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm5, xmmword ptr [rcx + 4*rsi]
	movdqu	xmm6, xmmword ptr [rcx + 4*rsi + 16]
	movdqa	xmm0, xmm4
	pcmpgtd	xmm0, xmm5
	pcmpeqd	xmm5, xmm2
	pxor	xmm5, xmm3
	movdqa	xmm1, xmm4
	pcmpgtd	xmm1, xmm6
	pcmpeqd	xmm6, xmm2
	pxor	xmm6, xmm3
	movdqa	xmm7, xmm4
	blendvps	xmm7, xmm5, xmm0
	movdqa	xmm5, xmm4
	movdqa	xmm0, xmm1
	blendvps	xmm5, xmm6, xmm0
	movups	xmmword ptr [r8 + 4*rsi], xmm7
	movups	xmmword ptr [r8 + 4*rsi + 16], xmm5
	movdqu	xmm5, xmmword ptr [rcx + 4*rsi + 32]
	movdqu	xmm6, xmmword ptr [rcx + 4*rsi + 48]
	movdqa	xmm0, xmm4
	pcmpgtd	xmm0, xmm5
	pcmpeqd	xmm5, xmm2
	pxor	xmm5, xmm3
	movdqa	xmm1, xmm4
	pcmpgtd	xmm1, xmm6
	pcmpeqd	xmm6, xmm2
	pxor	xmm6, xmm3
	movdqa	xmm7, xmm4
	blendvps	xmm7, xmm5, xmm0
	movdqa	xmm5, xmm4
	movdqa	xmm0, xmm1
	blendvps	xmm5, xmm6, xmm0
	movups	xmmword ptr [r8 + 4*rsi + 32], xmm7
	movups	xmmword ptr [r8 + 4*rsi + 48], xmm5
	add	rsi, 16
	add	rdi, 2
	jne	.LBB4_375
	jmp	.LBB4_926
.LBB4_499:
	mov	edx, eax
	and	edx, -4
	xor	esi, esi
	xorps	xmm2, xmm2
	movdqa	xmm8, xmmword ptr [rip + .LCPI4_5] # xmm8 = <1,1,u,u>
.LBB4_500:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm3, qword ptr [rcx + 4*rsi]   # xmm3 = mem[0],zero
	movsd	xmm5, qword ptr [rcx + 4*rsi + 8] # xmm5 = mem[0],zero
	movaps	xmm0, xmm3
	cmpordps	xmm0, xmm2
	movaps	xmm1, xmm5
	cmpordps	xmm1, xmm2
	movaps	xmm6, xmm3
	psrad	xmm6, 31
	por	xmm6, xmm8
	movaps	xmm7, xmm5
	psrad	xmm7, 31
	por	xmm7, xmm8
	cvtdq2ps	xmm6, xmm6
	cvtdq2ps	xmm7, xmm7
	movaps	xmm4, xmm3
	cmpneqps	xmm4, xmm2
	andps	xmm4, xmm6
	movaps	xmm6, xmm5
	cmpneqps	xmm6, xmm2
	andps	xmm6, xmm7
	blendvps	xmm3, xmm4, xmm0
	movaps	xmm0, xmm1
	blendvps	xmm5, xmm6, xmm0
	cvtps2pd	xmm0, xmm3
	cvtps2pd	xmm1, xmm5
	movups	xmmword ptr [r8 + 8*rsi], xmm0
	movupd	xmmword ptr [r8 + 8*rsi + 16], xmm1
	add	rsi, 4
	cmp	rdx, rsi
	jne	.LBB4_500
# %bb.501:
	cmp	rdx, rax
	je	.LBB4_498
.LBB4_502:
	xorps	xmm0, xmm0
.LBB4_503:                              # =>This Inner Loop Header: Depth=1
	movss	xmm1, dword ptr [rcx + 4*rdx]   # xmm1 = mem[0],zero,zero,zero
	ucomiss	xmm1, xmm1
	jp	.LBB4_505
# %bb.504:                              #   in Loop: Header=BB4_503 Depth=1
	movmskps	esi, xmm1
	and	esi, 1
	neg	esi
	or	esi, 1
	xorps	xmm2, xmm2
	cvtsi2ss	xmm2, esi
	cmpeqss	xmm1, xmm0
	andnps	xmm1, xmm2
.LBB4_505:                              #   in Loop: Header=BB4_503 Depth=1
	cvtss2sd	xmm1, xmm1
	movsd	qword ptr [r8 + 8*rdx], xmm1
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_503
	jmp	.LBB4_498
.LBB4_506:
	and	edx, -4
	xor	esi, esi
	movsd	xmm0, qword ptr [rip + .LCPI4_2] # xmm0 = mem[0],zero
	jmp	.LBB4_508
.LBB4_507:                              #   in Loop: Header=BB4_508 Depth=1
	movsd	qword ptr [r8 + 8*rsi + 24], xmm1
	add	rsi, 4
	cmp	rdx, rsi
	je	.LBB4_106
.LBB4_508:                              # =>This Inner Loop Header: Depth=1
	cmp	dword ptr [rcx + 4*rsi], 0
	movapd	xmm1, xmm0
	jne	.LBB4_509
# %bb.512:                              #   in Loop: Header=BB4_508 Depth=1
	xorpd	xmm1, xmm1
	movsd	qword ptr [r8 + 8*rsi], xmm1
	cmp	dword ptr [rcx + 4*rsi + 4], 0
	movapd	xmm1, xmm0
	je	.LBB4_513
.LBB4_510:                              #   in Loop: Header=BB4_508 Depth=1
	movsd	qword ptr [r8 + 8*rsi + 8], xmm1
	cmp	dword ptr [rcx + 4*rsi + 8], 0
	movapd	xmm1, xmm0
	jne	.LBB4_511
.LBB4_514:                              #   in Loop: Header=BB4_508 Depth=1
	xorpd	xmm1, xmm1
	movsd	qword ptr [r8 + 8*rsi + 16], xmm1
	cmp	dword ptr [rcx + 4*rsi + 12], 0
	movapd	xmm1, xmm0
	jne	.LBB4_507
	jmp	.LBB4_515
.LBB4_509:                              #   in Loop: Header=BB4_508 Depth=1
	movsd	qword ptr [r8 + 8*rsi], xmm1
	cmp	dword ptr [rcx + 4*rsi + 4], 0
	movapd	xmm1, xmm0
	jne	.LBB4_510
.LBB4_513:                              #   in Loop: Header=BB4_508 Depth=1
	xorpd	xmm1, xmm1
	movsd	qword ptr [r8 + 8*rsi + 8], xmm1
	cmp	dword ptr [rcx + 4*rsi + 8], 0
	movapd	xmm1, xmm0
	je	.LBB4_514
.LBB4_511:                              #   in Loop: Header=BB4_508 Depth=1
	movsd	qword ptr [r8 + 8*rsi + 16], xmm1
	cmp	dword ptr [rcx + 4*rsi + 12], 0
	movapd	xmm1, xmm0
	jne	.LBB4_507
.LBB4_515:                              #   in Loop: Header=BB4_508 Depth=1
	xorpd	xmm1, xmm1
	jmp	.LBB4_507
.LBB4_516:
	mov	esi, edx
	and	esi, -2
	xor	eax, eax
	movsd	xmm0, qword ptr [rip + .LCPI4_12] # xmm0 = mem[0],zero
	movsd	xmm1, qword ptr [rip + .LCPI4_2] # xmm1 = mem[0],zero
	jmp	.LBB4_518
.LBB4_517:                              #   in Loop: Header=BB4_518 Depth=1
	movsd	qword ptr [r8 + 8*rax + 8], xmm3
	add	rax, 2
	cmp	rsi, rax
	je	.LBB4_117
.LBB4_518:                              # =>This Inner Loop Header: Depth=1
	cmp	byte ptr [rcx + rax], 0
	movapd	xmm2, xmm0
	jne	.LBB4_519
# %bb.522:                              #   in Loop: Header=BB4_518 Depth=1
	xorpd	xmm2, xmm2
	movapd	xmm3, xmm1
	jle	.LBB4_523
.LBB4_520:                              #   in Loop: Header=BB4_518 Depth=1
	movsd	qword ptr [r8 + 8*rax], xmm3
	cmp	byte ptr [rcx + rax + 1], 0
	movapd	xmm2, xmm0
	jne	.LBB4_521
.LBB4_524:                              #   in Loop: Header=BB4_518 Depth=1
	xorpd	xmm2, xmm2
	movapd	xmm3, xmm1
	jg	.LBB4_517
	jmp	.LBB4_525
.LBB4_519:                              #   in Loop: Header=BB4_518 Depth=1
	movapd	xmm3, xmm1
	jg	.LBB4_520
.LBB4_523:                              #   in Loop: Header=BB4_518 Depth=1
	movapd	xmm3, xmm2
	movsd	qword ptr [r8 + 8*rax], xmm3
	cmp	byte ptr [rcx + rax + 1], 0
	movapd	xmm2, xmm0
	je	.LBB4_524
.LBB4_521:                              #   in Loop: Header=BB4_518 Depth=1
	movapd	xmm3, xmm1
	jg	.LBB4_517
.LBB4_525:                              #   in Loop: Header=BB4_518 Depth=1
	movapd	xmm3, xmm2
	jmp	.LBB4_517
.LBB4_526:
	and	edx, -4
	xor	esi, esi
	movsd	xmm0, qword ptr [rip + .LCPI4_2] # xmm0 = mem[0],zero
	jmp	.LBB4_528
.LBB4_527:                              #   in Loop: Header=BB4_528 Depth=1
	movsd	qword ptr [r8 + 8*rsi + 24], xmm1
	add	rsi, 4
	cmp	rdx, rsi
	je	.LBB4_126
.LBB4_528:                              # =>This Inner Loop Header: Depth=1
	cmp	qword ptr [rcx + 8*rsi], 0
	movapd	xmm1, xmm0
	jne	.LBB4_529
# %bb.532:                              #   in Loop: Header=BB4_528 Depth=1
	xorpd	xmm1, xmm1
	movsd	qword ptr [r8 + 8*rsi], xmm1
	cmp	qword ptr [rcx + 8*rsi + 8], 0
	movapd	xmm1, xmm0
	je	.LBB4_533
.LBB4_530:                              #   in Loop: Header=BB4_528 Depth=1
	movsd	qword ptr [r8 + 8*rsi + 8], xmm1
	cmp	qword ptr [rcx + 8*rsi + 16], 0
	movapd	xmm1, xmm0
	jne	.LBB4_531
.LBB4_534:                              #   in Loop: Header=BB4_528 Depth=1
	xorpd	xmm1, xmm1
	movsd	qword ptr [r8 + 8*rsi + 16], xmm1
	cmp	qword ptr [rcx + 8*rsi + 24], 0
	movapd	xmm1, xmm0
	jne	.LBB4_527
	jmp	.LBB4_535
.LBB4_529:                              #   in Loop: Header=BB4_528 Depth=1
	movsd	qword ptr [r8 + 8*rsi], xmm1
	cmp	qword ptr [rcx + 8*rsi + 8], 0
	movapd	xmm1, xmm0
	jne	.LBB4_530
.LBB4_533:                              #   in Loop: Header=BB4_528 Depth=1
	xorpd	xmm1, xmm1
	movsd	qword ptr [r8 + 8*rsi + 8], xmm1
	cmp	qword ptr [rcx + 8*rsi + 16], 0
	movapd	xmm1, xmm0
	je	.LBB4_534
.LBB4_531:                              #   in Loop: Header=BB4_528 Depth=1
	movsd	qword ptr [r8 + 8*rsi + 16], xmm1
	cmp	qword ptr [rcx + 8*rsi + 24], 0
	movapd	xmm1, xmm0
	jne	.LBB4_527
.LBB4_535:                              #   in Loop: Header=BB4_528 Depth=1
	xorpd	xmm1, xmm1
	jmp	.LBB4_527
.LBB4_536:
	and	edx, -4
	xor	esi, esi
	movsd	xmm0, qword ptr [rip + .LCPI4_2] # xmm0 = mem[0],zero
	jmp	.LBB4_538
.LBB4_537:                              #   in Loop: Header=BB4_538 Depth=1
	movsd	qword ptr [r8 + 8*rsi + 24], xmm1
	add	rsi, 4
	cmp	rdx, rsi
	je	.LBB4_137
.LBB4_538:                              # =>This Inner Loop Header: Depth=1
	cmp	word ptr [rcx + 2*rsi], 0
	movapd	xmm1, xmm0
	jne	.LBB4_539
# %bb.542:                              #   in Loop: Header=BB4_538 Depth=1
	xorpd	xmm1, xmm1
	movsd	qword ptr [r8 + 8*rsi], xmm1
	cmp	word ptr [rcx + 2*rsi + 2], 0
	movapd	xmm1, xmm0
	je	.LBB4_543
.LBB4_540:                              #   in Loop: Header=BB4_538 Depth=1
	movsd	qword ptr [r8 + 8*rsi + 8], xmm1
	cmp	word ptr [rcx + 2*rsi + 4], 0
	movapd	xmm1, xmm0
	jne	.LBB4_541
.LBB4_544:                              #   in Loop: Header=BB4_538 Depth=1
	xorpd	xmm1, xmm1
	movsd	qword ptr [r8 + 8*rsi + 16], xmm1
	cmp	word ptr [rcx + 2*rsi + 6], 0
	movapd	xmm1, xmm0
	jne	.LBB4_537
	jmp	.LBB4_545
.LBB4_539:                              #   in Loop: Header=BB4_538 Depth=1
	movsd	qword ptr [r8 + 8*rsi], xmm1
	cmp	word ptr [rcx + 2*rsi + 2], 0
	movapd	xmm1, xmm0
	jne	.LBB4_540
.LBB4_543:                              #   in Loop: Header=BB4_538 Depth=1
	xorpd	xmm1, xmm1
	movsd	qword ptr [r8 + 8*rsi + 8], xmm1
	cmp	word ptr [rcx + 2*rsi + 4], 0
	movapd	xmm1, xmm0
	je	.LBB4_544
.LBB4_541:                              #   in Loop: Header=BB4_538 Depth=1
	movsd	qword ptr [r8 + 8*rsi + 16], xmm1
	cmp	word ptr [rcx + 2*rsi + 6], 0
	movapd	xmm1, xmm0
	jne	.LBB4_537
.LBB4_545:                              #   in Loop: Header=BB4_538 Depth=1
	xorpd	xmm1, xmm1
	jmp	.LBB4_537
.LBB4_546:
	mov	esi, edx
	and	esi, -2
	xor	eax, eax
	movsd	xmm0, qword ptr [rip + .LCPI4_12] # xmm0 = mem[0],zero
	movsd	xmm1, qword ptr [rip + .LCPI4_2] # xmm1 = mem[0],zero
	jmp	.LBB4_548
.LBB4_547:                              #   in Loop: Header=BB4_548 Depth=1
	movsd	qword ptr [r8 + 8*rax + 8], xmm3
	add	rax, 2
	cmp	rsi, rax
	je	.LBB4_148
.LBB4_548:                              # =>This Inner Loop Header: Depth=1
	cmp	word ptr [rcx + 2*rax], 0
	movapd	xmm2, xmm0
	jne	.LBB4_549
# %bb.552:                              #   in Loop: Header=BB4_548 Depth=1
	xorpd	xmm2, xmm2
	movapd	xmm3, xmm1
	jle	.LBB4_553
.LBB4_550:                              #   in Loop: Header=BB4_548 Depth=1
	movsd	qword ptr [r8 + 8*rax], xmm3
	cmp	word ptr [rcx + 2*rax + 2], 0
	movapd	xmm2, xmm0
	jne	.LBB4_551
.LBB4_554:                              #   in Loop: Header=BB4_548 Depth=1
	xorpd	xmm2, xmm2
	movapd	xmm3, xmm1
	jg	.LBB4_547
	jmp	.LBB4_555
.LBB4_549:                              #   in Loop: Header=BB4_548 Depth=1
	movapd	xmm3, xmm1
	jg	.LBB4_550
.LBB4_553:                              #   in Loop: Header=BB4_548 Depth=1
	movapd	xmm3, xmm2
	movsd	qword ptr [r8 + 8*rax], xmm3
	cmp	word ptr [rcx + 2*rax + 2], 0
	movapd	xmm2, xmm0
	je	.LBB4_554
.LBB4_551:                              #   in Loop: Header=BB4_548 Depth=1
	movapd	xmm3, xmm1
	jg	.LBB4_547
.LBB4_555:                              #   in Loop: Header=BB4_548 Depth=1
	movapd	xmm3, xmm2
	jmp	.LBB4_547
.LBB4_556:
	mov	esi, edx
	and	esi, -2
	xor	eax, eax
	movsd	xmm0, qword ptr [rip + .LCPI4_12] # xmm0 = mem[0],zero
	movsd	xmm1, qword ptr [rip + .LCPI4_2] # xmm1 = mem[0],zero
	jmp	.LBB4_558
.LBB4_557:                              #   in Loop: Header=BB4_558 Depth=1
	movsd	qword ptr [r8 + 8*rax + 8], xmm3
	add	rax, 2
	cmp	rsi, rax
	je	.LBB4_157
.LBB4_558:                              # =>This Inner Loop Header: Depth=1
	cmp	qword ptr [rcx + 8*rax], 0
	movapd	xmm2, xmm0
	jne	.LBB4_559
# %bb.562:                              #   in Loop: Header=BB4_558 Depth=1
	xorpd	xmm2, xmm2
	movapd	xmm3, xmm1
	jle	.LBB4_563
.LBB4_560:                              #   in Loop: Header=BB4_558 Depth=1
	movsd	qword ptr [r8 + 8*rax], xmm3
	cmp	qword ptr [rcx + 8*rax + 8], 0
	movapd	xmm2, xmm0
	jne	.LBB4_561
.LBB4_564:                              #   in Loop: Header=BB4_558 Depth=1
	xorpd	xmm2, xmm2
	movapd	xmm3, xmm1
	jg	.LBB4_557
	jmp	.LBB4_565
.LBB4_559:                              #   in Loop: Header=BB4_558 Depth=1
	movapd	xmm3, xmm1
	jg	.LBB4_560
.LBB4_563:                              #   in Loop: Header=BB4_558 Depth=1
	movapd	xmm3, xmm2
	movsd	qword ptr [r8 + 8*rax], xmm3
	cmp	qword ptr [rcx + 8*rax + 8], 0
	movapd	xmm2, xmm0
	je	.LBB4_564
.LBB4_561:                              #   in Loop: Header=BB4_558 Depth=1
	movapd	xmm3, xmm1
	jg	.LBB4_557
.LBB4_565:                              #   in Loop: Header=BB4_558 Depth=1
	movapd	xmm3, xmm2
	jmp	.LBB4_557
.LBB4_566:
	and	edx, -4
	xor	esi, esi
	movsd	xmm0, qword ptr [rip + .LCPI4_2] # xmm0 = mem[0],zero
	jmp	.LBB4_568
.LBB4_567:                              #   in Loop: Header=BB4_568 Depth=1
	movsd	qword ptr [r8 + 8*rsi + 24], xmm1
	add	rsi, 4
	cmp	rdx, rsi
	je	.LBB4_166
.LBB4_568:                              # =>This Inner Loop Header: Depth=1
	cmp	byte ptr [rcx + rsi], 0
	movapd	xmm1, xmm0
	jne	.LBB4_569
# %bb.572:                              #   in Loop: Header=BB4_568 Depth=1
	xorpd	xmm1, xmm1
	movsd	qword ptr [r8 + 8*rsi], xmm1
	cmp	byte ptr [rcx + rsi + 1], 0
	movapd	xmm1, xmm0
	je	.LBB4_573
.LBB4_570:                              #   in Loop: Header=BB4_568 Depth=1
	movsd	qword ptr [r8 + 8*rsi + 8], xmm1
	cmp	byte ptr [rcx + rsi + 2], 0
	movapd	xmm1, xmm0
	jne	.LBB4_571
.LBB4_574:                              #   in Loop: Header=BB4_568 Depth=1
	xorpd	xmm1, xmm1
	movsd	qword ptr [r8 + 8*rsi + 16], xmm1
	cmp	byte ptr [rcx + rsi + 3], 0
	movapd	xmm1, xmm0
	jne	.LBB4_567
	jmp	.LBB4_575
.LBB4_569:                              #   in Loop: Header=BB4_568 Depth=1
	movsd	qword ptr [r8 + 8*rsi], xmm1
	cmp	byte ptr [rcx + rsi + 1], 0
	movapd	xmm1, xmm0
	jne	.LBB4_570
.LBB4_573:                              #   in Loop: Header=BB4_568 Depth=1
	xorpd	xmm1, xmm1
	movsd	qword ptr [r8 + 8*rsi + 8], xmm1
	cmp	byte ptr [rcx + rsi + 2], 0
	movapd	xmm1, xmm0
	je	.LBB4_574
.LBB4_571:                              #   in Loop: Header=BB4_568 Depth=1
	movsd	qword ptr [r8 + 8*rsi + 16], xmm1
	cmp	byte ptr [rcx + rsi + 3], 0
	movapd	xmm1, xmm0
	jne	.LBB4_567
.LBB4_575:                              #   in Loop: Header=BB4_568 Depth=1
	xorpd	xmm1, xmm1
	jmp	.LBB4_567
.LBB4_576:
	mov	esi, edx
	and	esi, -2
	xor	eax, eax
	movsd	xmm0, qword ptr [rip + .LCPI4_12] # xmm0 = mem[0],zero
	movsd	xmm1, qword ptr [rip + .LCPI4_2] # xmm1 = mem[0],zero
	jmp	.LBB4_578
.LBB4_577:                              #   in Loop: Header=BB4_578 Depth=1
	movsd	qword ptr [r8 + 8*rax + 8], xmm3
	add	rax, 2
	cmp	rsi, rax
	je	.LBB4_177
.LBB4_578:                              # =>This Inner Loop Header: Depth=1
	cmp	dword ptr [rcx + 4*rax], 0
	movapd	xmm2, xmm0
	jne	.LBB4_579
# %bb.582:                              #   in Loop: Header=BB4_578 Depth=1
	xorpd	xmm2, xmm2
	movapd	xmm3, xmm1
	jle	.LBB4_583
.LBB4_580:                              #   in Loop: Header=BB4_578 Depth=1
	movsd	qword ptr [r8 + 8*rax], xmm3
	cmp	dword ptr [rcx + 4*rax + 4], 0
	movapd	xmm2, xmm0
	jne	.LBB4_581
.LBB4_584:                              #   in Loop: Header=BB4_578 Depth=1
	xorpd	xmm2, xmm2
	movapd	xmm3, xmm1
	jg	.LBB4_577
	jmp	.LBB4_585
.LBB4_579:                              #   in Loop: Header=BB4_578 Depth=1
	movapd	xmm3, xmm1
	jg	.LBB4_580
.LBB4_583:                              #   in Loop: Header=BB4_578 Depth=1
	movapd	xmm3, xmm2
	movsd	qword ptr [r8 + 8*rax], xmm3
	cmp	dword ptr [rcx + 4*rax + 4], 0
	movapd	xmm2, xmm0
	je	.LBB4_584
.LBB4_581:                              #   in Loop: Header=BB4_578 Depth=1
	movapd	xmm3, xmm1
	jg	.LBB4_577
.LBB4_585:                              #   in Loop: Header=BB4_578 Depth=1
	movapd	xmm3, xmm2
	jmp	.LBB4_577
.LBB4_605:
	mov	esi, r10d
	and	esi, -2
	lea	rax, [rsi - 2]
	mov	r9, rax
	shr	r9
	add	r9, 1
	test	rax, rax
	je	.LBB4_808
# %bb.606:
	mov	r14, r9
	and	r14, -2
	neg	r14
	xor	edi, edi
	xorpd	xmm1, xmm1
	movapd	xmm2, xmmword ptr [rip + .LCPI4_0] # xmm2 = [-0.0E+0,-0.0E+0]
	movapd	xmm3, xmmword ptr [rip + .LCPI4_1] # xmm3 = [1.0E+0,1.0E+0]
	movsd	xmm4, qword ptr [rip + .LCPI4_3] # xmm4 = mem[0],zero
.LBB4_607:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm5, xmmword ptr [rcx + 8*rdi]
	movapd	xmm0, xmm5
	cmpunordpd	xmm0, xmm1
	movapd	xmm6, xmm5
	andpd	xmm6, xmm2
	orpd	xmm6, xmm3
	movapd	xmm7, xmm5
	cmpneqpd	xmm7, xmm1
	andpd	xmm7, xmm6
	blendvpd	xmm7, xmm5, xmm0
	movapd	xmm0, xmm7
	subsd	xmm0, xmm4
	cvttsd2si	rdx, xmm0
	xor	rdx, r11
	cvttsd2si	rbx, xmm7
	ucomisd	xmm7, xmm4
	cmovae	rbx, rdx
	unpckhpd	xmm7, xmm7                      # xmm7 = xmm7[1,1]
	movapd	xmm0, xmm7
	subsd	xmm0, xmm4
	cvttsd2si	rdx, xmm0
	xor	rdx, r11
	cvttsd2si	rax, xmm7
	ucomisd	xmm7, xmm4
	cmovae	rax, rdx
	movq	xmm0, rbx
	movq	xmm5, rax
	punpcklqdq	xmm0, xmm5              # xmm0 = xmm0[0],xmm5[0]
	movdqu	xmmword ptr [r8 + 8*rdi], xmm0
	movupd	xmm5, xmmword ptr [rcx + 8*rdi + 16]
	movapd	xmm0, xmm5
	cmpunordpd	xmm0, xmm1
	movapd	xmm6, xmm5
	andpd	xmm6, xmm2
	orpd	xmm6, xmm3
	movapd	xmm7, xmm5
	cmpneqpd	xmm7, xmm1
	andpd	xmm7, xmm6
	blendvpd	xmm7, xmm5, xmm0
	movapd	xmm0, xmm7
	subsd	xmm0, xmm4
	cvttsd2si	rax, xmm0
	xor	rax, r11
	cvttsd2si	rdx, xmm7
	ucomisd	xmm7, xmm4
	cmovae	rdx, rax
	unpckhpd	xmm7, xmm7                      # xmm7 = xmm7[1,1]
	movapd	xmm0, xmm7
	subsd	xmm0, xmm4
	cvttsd2si	rax, xmm0
	xor	rax, r11
	cvttsd2si	rbx, xmm7
	ucomisd	xmm7, xmm4
	movq	xmm0, rdx
	cmovae	rbx, rax
	movq	xmm5, rbx
	punpcklqdq	xmm0, xmm5              # xmm0 = xmm0[0],xmm5[0]
	movdqu	xmmword ptr [r8 + 8*rdi + 16], xmm0
	add	rdi, 4
	add	r14, 2
	jne	.LBB4_607
	jmp	.LBB4_809
.LBB4_378:
	mov	edx, eax
	and	edx, -8
	lea	rsi, [rdx - 8]
	mov	r9, rsi
	shr	r9, 3
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_934
# %bb.379:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm0, xmm0
	pcmpeqd	xmm1, xmm1
	movdqa	xmm2, xmmword ptr [rip + .LCPI4_18] # xmm2 = <1,1,1,1,u,u,u,u,u,u,u,u,u,u,u,u>
.LBB4_380:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm3, xmmword ptr [rcx + 4*rsi]
	movdqu	xmm4, xmmword ptr [rcx + 4*rsi + 16]
	pcmpeqd	xmm3, xmm0
	pxor	xmm3, xmm1
	packssdw	xmm3, xmm3
	packsswb	xmm3, xmm3
	pand	xmm3, xmm2
	pcmpeqd	xmm4, xmm0
	pxor	xmm4, xmm1
	packssdw	xmm4, xmm4
	packsswb	xmm4, xmm4
	pand	xmm4, xmm2
	movd	dword ptr [r8 + rsi], xmm3
	movd	dword ptr [r8 + rsi + 4], xmm4
	movdqu	xmm3, xmmword ptr [rcx + 4*rsi + 32]
	movdqu	xmm4, xmmword ptr [rcx + 4*rsi + 48]
	pcmpeqd	xmm3, xmm0
	pxor	xmm3, xmm1
	packssdw	xmm3, xmm3
	packsswb	xmm3, xmm3
	pand	xmm3, xmm2
	pcmpeqd	xmm4, xmm0
	pxor	xmm4, xmm1
	packssdw	xmm4, xmm4
	packsswb	xmm4, xmm4
	pand	xmm4, xmm2
	movd	dword ptr [r8 + rsi + 8], xmm3
	movd	dword ptr [r8 + rsi + 12], xmm4
	add	rsi, 16
	add	rdi, 2
	jne	.LBB4_380
	jmp	.LBB4_935
.LBB4_386:
	mov	esi, r10d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r9, rax
	shr	r9, 5
	add	r9, 1
	test	rax, rax
	je	.LBB4_942
# %bb.387:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	eax, eax
	pxor	xmm2, xmm2
	pcmpeqd	xmm3, xmm3
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_21] # xmm4 = [1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]
.LBB4_388:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm5, xmmword ptr [rcx + rax]
	movdqu	xmm6, xmmword ptr [rcx + rax + 16]
	movdqa	xmm0, xmm4
	pcmpgtb	xmm0, xmm5
	pcmpeqb	xmm5, xmm2
	pxor	xmm5, xmm3
	movdqa	xmm1, xmm4
	pcmpgtb	xmm1, xmm6
	pcmpeqb	xmm6, xmm2
	pxor	xmm6, xmm3
	movdqa	xmm7, xmm4
	pblendvb	xmm7, xmm5, xmm0
	movdqa	xmm5, xmm4
	movdqa	xmm0, xmm1
	pblendvb	xmm5, xmm6, xmm0
	movdqu	xmmword ptr [r8 + rax], xmm7
	movdqu	xmmword ptr [r8 + rax + 16], xmm5
	movdqu	xmm5, xmmword ptr [rcx + rax + 32]
	movdqu	xmm6, xmmword ptr [rcx + rax + 48]
	movdqa	xmm0, xmm4
	pcmpgtb	xmm0, xmm5
	pcmpeqb	xmm5, xmm2
	pxor	xmm5, xmm3
	movdqa	xmm1, xmm4
	pcmpgtb	xmm1, xmm6
	pcmpeqb	xmm6, xmm2
	pxor	xmm6, xmm3
	movdqa	xmm7, xmm4
	pblendvb	xmm7, xmm5, xmm0
	movdqa	xmm5, xmm4
	movdqa	xmm0, xmm1
	pblendvb	xmm5, xmm6, xmm0
	movdqu	xmmword ptr [r8 + rax + 32], xmm7
	movdqu	xmmword ptr [r8 + rax + 48], xmm5
	add	rax, 64
	add	rdi, 2
	jne	.LBB4_388
	jmp	.LBB4_943
.LBB4_391:
	mov	edx, r10d
	and	edx, -16
	lea	rsi, [rdx - 16]
	mov	r9, rsi
	shr	r9, 4
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_814
# %bb.392:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm2, xmm2
	pcmpeqd	xmm3, xmm3
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_19] # xmm4 = [1,1,1,1,1,1,1,1]
.LBB4_393:                              # =>This Inner Loop Header: Depth=1
	movq	xmm5, qword ptr [rcx + rsi]     # xmm5 = mem[0],zero
	movq	xmm6, qword ptr [rcx + rsi + 8] # xmm6 = mem[0],zero
	movdqa	xmm0, xmm5
	pcmpgtb	xmm0, xmm2
	pmovsxbw	xmm0, xmm0
	movdqa	xmm1, xmm6
	pcmpgtb	xmm1, xmm2
	pmovsxbw	xmm1, xmm1
	pcmpeqb	xmm5, xmm2
	pxor	xmm5, xmm3
	pmovsxbw	xmm5, xmm5
	pcmpeqb	xmm6, xmm2
	pxor	xmm6, xmm3
	pmovsxbw	xmm6, xmm6
	pblendvb	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	pblendvb	xmm6, xmm4, xmm0
	movdqu	xmmword ptr [r8 + 2*rsi], xmm5
	movdqu	xmmword ptr [r8 + 2*rsi + 16], xmm6
	movq	xmm5, qword ptr [rcx + rsi + 16] # xmm5 = mem[0],zero
	movq	xmm6, qword ptr [rcx + rsi + 24] # xmm6 = mem[0],zero
	movdqa	xmm0, xmm5
	pcmpgtb	xmm0, xmm2
	pmovsxbw	xmm0, xmm0
	movdqa	xmm1, xmm6
	pcmpgtb	xmm1, xmm2
	pmovsxbw	xmm1, xmm1
	pcmpeqb	xmm5, xmm2
	pxor	xmm5, xmm3
	pmovsxbw	xmm5, xmm5
	pcmpeqb	xmm6, xmm2
	pxor	xmm6, xmm3
	pmovsxbw	xmm6, xmm6
	pblendvb	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	pblendvb	xmm6, xmm4, xmm0
	movdqu	xmmword ptr [r8 + 2*rsi + 32], xmm5
	movdqu	xmmword ptr [r8 + 2*rsi + 48], xmm6
	add	rsi, 32
	add	rdi, 2
	jne	.LBB4_393
	jmp	.LBB4_815
.LBB4_396:
	mov	edx, eax
	and	edx, -4
	lea	rsi, [rdx - 4]
	mov	r9, rsi
	shr	r9, 2
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_951
# %bb.397:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm0, xmm0
	pcmpeqd	xmm1, xmm1
	movdqa	xmm2, xmmword ptr [rip + .LCPI4_15] # xmm2 = <1,1,u,u,u,u,u,u,u,u,u,u,u,u,u,u>
.LBB4_398:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm3, xmmword ptr [rcx + 8*rsi]
	movdqu	xmm4, xmmword ptr [rcx + 8*rsi + 16]
	pcmpeqq	xmm3, xmm0
	pxor	xmm3, xmm1
	packssdw	xmm3, xmm3
	packssdw	xmm3, xmm3
	packsswb	xmm3, xmm3
	pand	xmm3, xmm2
	pcmpeqq	xmm4, xmm0
	pxor	xmm4, xmm1
	packssdw	xmm4, xmm4
	packssdw	xmm4, xmm4
	packsswb	xmm4, xmm4
	pextrw	word ptr [r8 + rsi], xmm3, 0
	pand	xmm4, xmm2
	pextrw	word ptr [r8 + rsi + 2], xmm4, 0
	movdqu	xmm3, xmmword ptr [rcx + 8*rsi + 32]
	movdqu	xmm4, xmmword ptr [rcx + 8*rsi + 48]
	pcmpeqq	xmm3, xmm0
	pxor	xmm3, xmm1
	packssdw	xmm3, xmm3
	packssdw	xmm3, xmm3
	packsswb	xmm3, xmm3
	pand	xmm3, xmm2
	pcmpeqq	xmm4, xmm0
	pxor	xmm4, xmm1
	packssdw	xmm4, xmm4
	packssdw	xmm4, xmm4
	packsswb	xmm4, xmm4
	pextrw	word ptr [r8 + rsi + 4], xmm3, 0
	pand	xmm4, xmm2
	pextrw	word ptr [r8 + rsi + 6], xmm4, 0
	add	rsi, 8
	add	rdi, 2
	jne	.LBB4_398
	jmp	.LBB4_952
.LBB4_404:
	mov	edx, eax
	and	edx, -16
	lea	rsi, [rdx - 16]
	mov	r9, rsi
	shr	r9, 4
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_959
# %bb.405:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm0, xmm0
	pcmpeqd	xmm1, xmm1
	movdqa	xmm2, xmmword ptr [rip + .LCPI4_20] # xmm2 = <1,1,1,1,1,1,1,1,u,u,u,u,u,u,u,u>
.LBB4_406:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm3, xmmword ptr [rcx + 2*rsi]
	movdqu	xmm4, xmmword ptr [rcx + 2*rsi + 16]
	pcmpeqw	xmm3, xmm0
	pxor	xmm3, xmm1
	packsswb	xmm3, xmm3
	pand	xmm3, xmm2
	pcmpeqw	xmm4, xmm0
	pxor	xmm4, xmm1
	packsswb	xmm4, xmm4
	pand	xmm4, xmm2
	punpcklqdq	xmm3, xmm4              # xmm3 = xmm3[0],xmm4[0]
	movdqu	xmmword ptr [r8 + rsi], xmm3
	movdqu	xmm3, xmmword ptr [rcx + 2*rsi + 32]
	movdqu	xmm4, xmmword ptr [rcx + 2*rsi + 48]
	pcmpeqw	xmm3, xmm0
	pxor	xmm3, xmm1
	packsswb	xmm3, xmm3
	pand	xmm3, xmm2
	pcmpeqw	xmm4, xmm0
	pxor	xmm4, xmm1
	packsswb	xmm4, xmm4
	pand	xmm4, xmm2
	punpcklqdq	xmm3, xmm4              # xmm3 = xmm3[0],xmm4[0]
	movdqu	xmmword ptr [r8 + rsi + 16], xmm3
	add	rsi, 32
	add	rdi, 2
	jne	.LBB4_406
	jmp	.LBB4_960
.LBB4_409:
	mov	edx, r10d
	and	edx, -16
	lea	rsi, [rdx - 16]
	mov	r9, rsi
	shr	r9, 4
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_967
# %bb.410:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm0, xmm0
	movdqa	xmm1, xmmword ptr [rip + .LCPI4_19] # xmm1 = [1,1,1,1,1,1,1,1]
.LBB4_411:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm2, xmmword ptr [rcx + 2*rsi]
	movdqu	xmm3, xmmword ptr [rcx + 2*rsi + 16]
	pcmpeqw	xmm2, xmm0
	pandn	xmm2, xmm1
	pcmpeqw	xmm3, xmm0
	pandn	xmm3, xmm1
	movdqu	xmmword ptr [r8 + 2*rsi], xmm2
	movdqu	xmmword ptr [r8 + 2*rsi + 16], xmm3
	movdqu	xmm2, xmmword ptr [rcx + 2*rsi + 32]
	movdqu	xmm3, xmmword ptr [rcx + 2*rsi + 48]
	pcmpeqw	xmm2, xmm0
	pandn	xmm2, xmm1
	pcmpeqw	xmm3, xmm0
	pandn	xmm3, xmm1
	movdqu	xmmword ptr [r8 + 2*rsi + 32], xmm2
	movdqu	xmmword ptr [r8 + 2*rsi + 48], xmm3
	add	rsi, 32
	add	rdi, 2
	jne	.LBB4_411
	jmp	.LBB4_968
.LBB4_414:
	mov	esi, r10d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r9, rax
	shr	r9, 4
	add	r9, 1
	test	rax, rax
	je	.LBB4_975
# %bb.415:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	eax, eax
	pxor	xmm2, xmm2
	pcmpeqd	xmm3, xmm3
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_20] # xmm4 = <1,1,1,1,1,1,1,1,u,u,u,u,u,u,u,u>
.LBB4_416:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm5, xmmword ptr [rcx + 2*rax]
	movdqu	xmm6, xmmword ptr [rcx + 2*rax + 16]
	movdqa	xmm0, xmm5
	pcmpgtw	xmm0, xmm2
	packsswb	xmm0, xmm0
	movdqa	xmm1, xmm6
	pcmpgtw	xmm1, xmm2
	packsswb	xmm1, xmm1
	pcmpeqw	xmm5, xmm2
	pxor	xmm5, xmm3
	packsswb	xmm5, xmm5
	pcmpeqw	xmm6, xmm2
	pxor	xmm6, xmm3
	packsswb	xmm6, xmm6
	pblendvb	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	pblendvb	xmm6, xmm4, xmm0
	punpcklqdq	xmm5, xmm6              # xmm5 = xmm5[0],xmm6[0]
	movdqu	xmmword ptr [r8 + rax], xmm5
	movdqu	xmm5, xmmword ptr [rcx + 2*rax + 32]
	movdqu	xmm6, xmmword ptr [rcx + 2*rax + 48]
	movdqa	xmm0, xmm5
	pcmpgtw	xmm0, xmm2
	packsswb	xmm0, xmm0
	movdqa	xmm1, xmm6
	pcmpgtw	xmm1, xmm2
	packsswb	xmm1, xmm1
	pcmpeqw	xmm5, xmm2
	pxor	xmm5, xmm3
	packsswb	xmm5, xmm5
	pcmpeqw	xmm6, xmm2
	pxor	xmm6, xmm3
	packsswb	xmm6, xmm6
	pblendvb	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	pblendvb	xmm6, xmm4, xmm0
	punpcklqdq	xmm5, xmm6              # xmm5 = xmm5[0],xmm6[0]
	movdqu	xmmword ptr [r8 + rax + 16], xmm5
	add	rax, 32
	add	rdi, 2
	jne	.LBB4_416
	jmp	.LBB4_976
.LBB4_419:
	mov	edx, r11d
	and	edx, -16
	lea	rsi, [rdx - 16]
	mov	r9, rsi
	shr	r9, 4
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_984
# %bb.420:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm2, xmm2
	pcmpeqd	xmm3, xmm3
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_19] # xmm4 = [1,1,1,1,1,1,1,1]
.LBB4_421:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm5, xmmword ptr [rcx + 2*rsi]
	movdqu	xmm6, xmmword ptr [rcx + 2*rsi + 16]
	movdqa	xmm0, xmm4
	pcmpgtw	xmm0, xmm5
	pcmpeqw	xmm5, xmm2
	pxor	xmm5, xmm3
	movdqa	xmm1, xmm4
	pcmpgtw	xmm1, xmm6
	pcmpeqw	xmm6, xmm2
	pxor	xmm6, xmm3
	movdqa	xmm7, xmm4
	pblendvb	xmm7, xmm5, xmm0
	movdqa	xmm5, xmm4
	movdqa	xmm0, xmm1
	pblendvb	xmm5, xmm6, xmm0
	movdqu	xmmword ptr [r8 + 2*rsi], xmm7
	movdqu	xmmword ptr [r8 + 2*rsi + 16], xmm5
	movdqu	xmm5, xmmword ptr [rcx + 2*rsi + 32]
	movdqu	xmm6, xmmword ptr [rcx + 2*rsi + 48]
	movdqa	xmm0, xmm4
	pcmpgtw	xmm0, xmm5
	pcmpeqw	xmm5, xmm2
	pxor	xmm5, xmm3
	movdqa	xmm1, xmm4
	pcmpgtw	xmm1, xmm6
	pcmpeqw	xmm6, xmm2
	pxor	xmm6, xmm3
	movdqa	xmm7, xmm4
	pblendvb	xmm7, xmm5, xmm0
	movdqa	xmm5, xmm4
	movdqa	xmm0, xmm1
	pblendvb	xmm5, xmm6, xmm0
	movdqu	xmmword ptr [r8 + 2*rsi + 32], xmm7
	movdqu	xmmword ptr [r8 + 2*rsi + 48], xmm5
	add	rsi, 32
	add	rdi, 2
	jne	.LBB4_421
	jmp	.LBB4_985
.LBB4_424:
	mov	esi, r10d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r9, rax
	shr	r9, 2
	add	r9, 1
	test	rax, rax
	je	.LBB4_993
# %bb.425:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	eax, eax
	pxor	xmm2, xmm2
	pcmpeqd	xmm3, xmm3
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_15] # xmm4 = <1,1,u,u,u,u,u,u,u,u,u,u,u,u,u,u>
.LBB4_426:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm5, xmmword ptr [rcx + 8*rax]
	movdqu	xmm6, xmmword ptr [rcx + 8*rax + 16]
	movdqa	xmm0, xmm5
	pcmpgtq	xmm0, xmm2
	packssdw	xmm0, xmm0
	packssdw	xmm0, xmm0
	packsswb	xmm0, xmm0
	movdqa	xmm1, xmm6
	pcmpgtq	xmm1, xmm2
	packssdw	xmm1, xmm1
	packssdw	xmm1, xmm1
	packsswb	xmm1, xmm1
	pcmpeqq	xmm5, xmm2
	pxor	xmm5, xmm3
	packssdw	xmm5, xmm5
	packssdw	xmm5, xmm5
	packsswb	xmm5, xmm5
	pcmpeqq	xmm6, xmm2
	pxor	xmm6, xmm3
	packssdw	xmm6, xmm6
	packssdw	xmm6, xmm6
	packsswb	xmm6, xmm6
	pblendvb	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	pblendvb	xmm6, xmm4, xmm0
	pextrw	word ptr [r8 + rax], xmm5, 0
	pextrw	word ptr [r8 + rax + 2], xmm6, 0
	movdqu	xmm5, xmmword ptr [rcx + 8*rax + 32]
	movdqu	xmm6, xmmword ptr [rcx + 8*rax + 48]
	movdqa	xmm0, xmm5
	pcmpgtq	xmm0, xmm2
	packssdw	xmm0, xmm0
	packssdw	xmm0, xmm0
	packsswb	xmm0, xmm0
	movdqa	xmm1, xmm6
	pcmpgtq	xmm1, xmm2
	packssdw	xmm1, xmm1
	packssdw	xmm1, xmm1
	packsswb	xmm1, xmm1
	pcmpeqq	xmm5, xmm2
	pxor	xmm5, xmm3
	packssdw	xmm5, xmm5
	packssdw	xmm5, xmm5
	packsswb	xmm5, xmm5
	pcmpeqq	xmm6, xmm2
	pxor	xmm6, xmm3
	packssdw	xmm6, xmm6
	packssdw	xmm6, xmm6
	packsswb	xmm6, xmm6
	pblendvb	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	pblendvb	xmm6, xmm4, xmm0
	pextrw	word ptr [r8 + rax + 4], xmm5, 0
	pextrw	word ptr [r8 + rax + 6], xmm6, 0
	add	rax, 8
	add	rdi, 2
	jne	.LBB4_426
	jmp	.LBB4_994
.LBB4_432:
	mov	edx, eax
	and	edx, -32
	lea	rsi, [rdx - 32]
	mov	r9, rsi
	shr	r9, 5
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_1002
# %bb.433:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm0, xmm0
	movdqa	xmm1, xmmword ptr [rip + .LCPI4_21] # xmm1 = [1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]
.LBB4_434:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm2, xmmword ptr [rcx + rsi]
	movdqu	xmm3, xmmword ptr [rcx + rsi + 16]
	pcmpeqb	xmm2, xmm0
	pandn	xmm2, xmm1
	pcmpeqb	xmm3, xmm0
	pandn	xmm3, xmm1
	movdqu	xmmword ptr [r8 + rsi], xmm2
	movdqu	xmmword ptr [r8 + rsi + 16], xmm3
	movdqu	xmm2, xmmword ptr [rcx + rsi + 32]
	movdqu	xmm3, xmmword ptr [rcx + rsi + 48]
	pcmpeqb	xmm2, xmm0
	pandn	xmm2, xmm1
	pcmpeqb	xmm3, xmm0
	pandn	xmm3, xmm1
	movdqu	xmmword ptr [r8 + rsi + 32], xmm2
	movdqu	xmmword ptr [r8 + rsi + 48], xmm3
	add	rsi, 64
	add	rdi, 2
	jne	.LBB4_434
	jmp	.LBB4_1003
.LBB4_437:
	mov	edx, r10d
	and	edx, -16
	lea	rsi, [rdx - 16]
	mov	r9, rsi
	shr	r9, 4
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_823
# %bb.438:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm0, xmm0
	pcmpeqd	xmm1, xmm1
	movdqa	xmm2, xmmword ptr [rip + .LCPI4_19] # xmm2 = [1,1,1,1,1,1,1,1]
.LBB4_439:                              # =>This Inner Loop Header: Depth=1
	movq	xmm3, qword ptr [rcx + rsi]     # xmm3 = mem[0],zero
	movq	xmm4, qword ptr [rcx + rsi + 8] # xmm4 = mem[0],zero
	pcmpeqb	xmm3, xmm0
	pxor	xmm3, xmm1
	pmovzxbw	xmm3, xmm3                      # xmm3 = xmm3[0],zero,xmm3[1],zero,xmm3[2],zero,xmm3[3],zero,xmm3[4],zero,xmm3[5],zero,xmm3[6],zero,xmm3[7],zero
	pand	xmm3, xmm2
	pcmpeqb	xmm4, xmm0
	pxor	xmm4, xmm1
	pmovzxbw	xmm4, xmm4                      # xmm4 = xmm4[0],zero,xmm4[1],zero,xmm4[2],zero,xmm4[3],zero,xmm4[4],zero,xmm4[5],zero,xmm4[6],zero,xmm4[7],zero
	pand	xmm4, xmm2
	movdqu	xmmword ptr [r8 + 2*rsi], xmm3
	movdqu	xmmword ptr [r8 + 2*rsi + 16], xmm4
	movq	xmm3, qword ptr [rcx + rsi + 16] # xmm3 = mem[0],zero
	movq	xmm4, qword ptr [rcx + rsi + 24] # xmm4 = mem[0],zero
	pcmpeqb	xmm3, xmm0
	pxor	xmm3, xmm1
	pmovzxbw	xmm3, xmm3                      # xmm3 = xmm3[0],zero,xmm3[1],zero,xmm3[2],zero,xmm3[3],zero,xmm3[4],zero,xmm3[5],zero,xmm3[6],zero,xmm3[7],zero
	pand	xmm3, xmm2
	pcmpeqb	xmm4, xmm0
	pxor	xmm4, xmm1
	pmovzxbw	xmm4, xmm4                      # xmm4 = xmm4[0],zero,xmm4[1],zero,xmm4[2],zero,xmm4[3],zero,xmm4[4],zero,xmm4[5],zero,xmm4[6],zero,xmm4[7],zero
	pand	xmm4, xmm2
	movdqu	xmmword ptr [r8 + 2*rsi + 32], xmm3
	movdqu	xmmword ptr [r8 + 2*rsi + 48], xmm4
	add	rsi, 32
	add	rdi, 2
	jne	.LBB4_439
	jmp	.LBB4_824
.LBB4_442:
	mov	esi, r10d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r9, rax
	shr	r9, 3
	add	r9, 1
	test	rax, rax
	je	.LBB4_1010
# %bb.443:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	eax, eax
	pxor	xmm2, xmm2
	pcmpeqd	xmm3, xmm3
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_18] # xmm4 = <1,1,1,1,u,u,u,u,u,u,u,u,u,u,u,u>
.LBB4_444:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm5, xmmword ptr [rcx + 4*rax]
	movdqu	xmm6, xmmword ptr [rcx + 4*rax + 16]
	movdqa	xmm0, xmm5
	pcmpgtd	xmm0, xmm2
	packssdw	xmm0, xmm0
	packsswb	xmm0, xmm0
	movdqa	xmm1, xmm6
	pcmpgtd	xmm1, xmm2
	packssdw	xmm1, xmm1
	packsswb	xmm1, xmm1
	pcmpeqd	xmm5, xmm2
	pxor	xmm5, xmm3
	packssdw	xmm5, xmm5
	packsswb	xmm5, xmm5
	pcmpeqd	xmm6, xmm2
	pxor	xmm6, xmm3
	packssdw	xmm6, xmm6
	packsswb	xmm6, xmm6
	pblendvb	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	pblendvb	xmm6, xmm4, xmm0
	movd	dword ptr [r8 + rax], xmm5
	movd	dword ptr [r8 + rax + 4], xmm6
	movdqu	xmm5, xmmword ptr [rcx + 4*rax + 32]
	movdqu	xmm6, xmmword ptr [rcx + 4*rax + 48]
	movdqa	xmm0, xmm5
	pcmpgtd	xmm0, xmm2
	packssdw	xmm0, xmm0
	packsswb	xmm0, xmm0
	movdqa	xmm1, xmm6
	pcmpgtd	xmm1, xmm2
	packssdw	xmm1, xmm1
	packsswb	xmm1, xmm1
	pcmpeqd	xmm5, xmm2
	pxor	xmm5, xmm3
	packssdw	xmm5, xmm5
	packsswb	xmm5, xmm5
	pcmpeqd	xmm6, xmm2
	pxor	xmm6, xmm3
	packssdw	xmm6, xmm6
	packsswb	xmm6, xmm6
	pblendvb	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	pblendvb	xmm6, xmm4, xmm0
	movd	dword ptr [r8 + rax + 8], xmm5
	movd	dword ptr [r8 + rax + 12], xmm6
	add	rax, 16
	add	rdi, 2
	jne	.LBB4_444
	jmp	.LBB4_1011
.LBB4_453:
	mov	edx, r10d
	and	edx, -4
	lea	rsi, [rdx - 4]
	mov	r9, rsi
	shr	r9, 2
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_831
# %bb.454:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm2, xmm2
	pcmpeqd	xmm3, xmm3
	movapd	xmm4, xmmword ptr [rip + .LCPI4_13] # xmm4 = [1,1]
.LBB4_455:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rcx + rsi]
	movd	xmm5, eax
	movzx	eax, word ptr [rcx + rsi + 2]
	movd	xmm6, eax
	movdqa	xmm0, xmm5
	pcmpgtb	xmm0, xmm2
	pmovsxbq	xmm0, xmm0
	movdqa	xmm1, xmm6
	pcmpgtb	xmm1, xmm2
	pmovsxbq	xmm1, xmm1
	pcmpeqb	xmm5, xmm2
	pxor	xmm5, xmm3
	pmovsxbq	xmm5, xmm5
	pcmpeqb	xmm6, xmm2
	pxor	xmm6, xmm3
	pmovsxbq	xmm6, xmm6
	blendvpd	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	blendvpd	xmm6, xmm4, xmm0
	movupd	xmmword ptr [r8 + 8*rsi], xmm5
	movupd	xmmword ptr [r8 + 8*rsi + 16], xmm6
	movzx	eax, word ptr [rcx + rsi + 4]
	movd	xmm5, eax
	movzx	eax, word ptr [rcx + rsi + 6]
	movd	xmm6, eax
	movdqa	xmm0, xmm5
	pcmpgtb	xmm0, xmm2
	pmovsxbq	xmm0, xmm0
	movdqa	xmm1, xmm6
	pcmpgtb	xmm1, xmm2
	pmovsxbq	xmm1, xmm1
	pcmpeqb	xmm5, xmm2
	pxor	xmm5, xmm3
	pmovsxbq	xmm5, xmm5
	pcmpeqb	xmm6, xmm2
	pxor	xmm6, xmm3
	pmovsxbq	xmm6, xmm6
	blendvpd	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	blendvpd	xmm6, xmm4, xmm0
	movupd	xmmword ptr [r8 + 8*rsi + 32], xmm5
	movupd	xmmword ptr [r8 + 8*rsi + 48], xmm6
	add	rsi, 8
	add	rdi, 2
	jne	.LBB4_455
	jmp	.LBB4_832
.LBB4_458:
	mov	edx, r10d
	and	edx, -4
	lea	rsi, [rdx - 4]
	mov	r9, rsi
	shr	r9, 2
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_840
# %bb.459:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm0, xmm0
	movdqa	xmm1, xmmword ptr [rip + .LCPI4_13] # xmm1 = [1,1]
.LBB4_460:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm2, xmmword ptr [rcx + 8*rsi]
	movdqu	xmm3, xmmword ptr [rcx + 8*rsi + 16]
	pcmpeqq	xmm2, xmm0
	pandn	xmm2, xmm1
	pcmpeqq	xmm3, xmm0
	pandn	xmm3, xmm1
	movdqu	xmmword ptr [r8 + 8*rsi], xmm2
	movdqu	xmmword ptr [r8 + 8*rsi + 16], xmm3
	movdqu	xmm2, xmmword ptr [rcx + 8*rsi + 32]
	movdqu	xmm3, xmmword ptr [rcx + 8*rsi + 48]
	pcmpeqq	xmm2, xmm0
	pandn	xmm2, xmm1
	pcmpeqq	xmm3, xmm0
	pandn	xmm3, xmm1
	movdqu	xmmword ptr [r8 + 8*rsi + 32], xmm2
	movdqu	xmmword ptr [r8 + 8*rsi + 48], xmm3
	add	rsi, 8
	add	rdi, 2
	jne	.LBB4_460
	jmp	.LBB4_841
.LBB4_469:
	mov	edx, r11d
	and	edx, -4
	lea	rsi, [rdx - 4]
	mov	r9, rsi
	shr	r9, 2
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_1019
# %bb.470:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm2, xmm2
	pcmpeqd	xmm3, xmm3
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_13] # xmm4 = [1,1]
.LBB4_471:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm5, xmmword ptr [rcx + 8*rsi]
	movdqu	xmm6, xmmword ptr [rcx + 8*rsi + 16]
	movdqa	xmm0, xmm4
	pcmpgtq	xmm0, xmm5
	pcmpeqq	xmm5, xmm2
	pxor	xmm5, xmm3
	movdqa	xmm1, xmm4
	pcmpgtq	xmm1, xmm6
	pcmpeqq	xmm6, xmm2
	pxor	xmm6, xmm3
	movdqa	xmm7, xmm4
	blendvpd	xmm7, xmm5, xmm0
	movdqa	xmm5, xmm4
	movdqa	xmm0, xmm1
	blendvpd	xmm5, xmm6, xmm0
	movupd	xmmword ptr [r8 + 8*rsi], xmm7
	movupd	xmmword ptr [r8 + 8*rsi + 16], xmm5
	movdqu	xmm5, xmmword ptr [rcx + 8*rsi + 32]
	movdqu	xmm6, xmmword ptr [rcx + 8*rsi + 48]
	movdqa	xmm0, xmm4
	pcmpgtq	xmm0, xmm5
	pcmpeqq	xmm5, xmm2
	pxor	xmm5, xmm3
	movdqa	xmm1, xmm4
	pcmpgtq	xmm1, xmm6
	pcmpeqq	xmm6, xmm2
	pxor	xmm6, xmm3
	movdqa	xmm7, xmm4
	blendvpd	xmm7, xmm5, xmm0
	movdqa	xmm5, xmm4
	movdqa	xmm0, xmm1
	blendvpd	xmm5, xmm6, xmm0
	movupd	xmmword ptr [r8 + 8*rsi + 32], xmm7
	movupd	xmmword ptr [r8 + 8*rsi + 48], xmm5
	add	rsi, 8
	add	rdi, 2
	jne	.LBB4_471
	jmp	.LBB4_1020
.LBB4_474:
	mov	edx, r10d
	and	edx, -4
	lea	rsi, [rdx - 4]
	mov	r9, rsi
	shr	r9, 2
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_848
# %bb.475:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm0, xmm0
	pcmpeqd	xmm1, xmm1
	movdqa	xmm2, xmmword ptr [rip + .LCPI4_13] # xmm2 = [1,1]
.LBB4_476:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rcx + rsi]
	movd	xmm3, eax
	movzx	eax, word ptr [rcx + rsi + 2]
	movd	xmm4, eax
	pcmpeqb	xmm3, xmm0
	pxor	xmm3, xmm1
	pmovzxbq	xmm3, xmm3                      # xmm3 = xmm3[0],zero,zero,zero,zero,zero,zero,zero,xmm3[1],zero,zero,zero,zero,zero,zero,zero
	pand	xmm3, xmm2
	pcmpeqb	xmm4, xmm0
	pxor	xmm4, xmm1
	pmovzxbq	xmm4, xmm4                      # xmm4 = xmm4[0],zero,zero,zero,zero,zero,zero,zero,xmm4[1],zero,zero,zero,zero,zero,zero,zero
	pand	xmm4, xmm2
	movdqu	xmmword ptr [r8 + 8*rsi], xmm3
	movdqu	xmmword ptr [r8 + 8*rsi + 16], xmm4
	movzx	eax, word ptr [rcx + rsi + 4]
	movd	xmm3, eax
	movzx	eax, word ptr [rcx + rsi + 6]
	movd	xmm4, eax
	pcmpeqb	xmm3, xmm0
	pxor	xmm3, xmm1
	pmovzxbq	xmm3, xmm3                      # xmm3 = xmm3[0],zero,zero,zero,zero,zero,zero,zero,xmm3[1],zero,zero,zero,zero,zero,zero,zero
	pand	xmm3, xmm2
	pcmpeqb	xmm4, xmm0
	pxor	xmm4, xmm1
	pmovzxbq	xmm4, xmm4                      # xmm4 = xmm4[0],zero,zero,zero,zero,zero,zero,zero,xmm4[1],zero,zero,zero,zero,zero,zero,zero
	pand	xmm4, xmm2
	movdqu	xmmword ptr [r8 + 8*rsi + 32], xmm3
	movdqu	xmmword ptr [r8 + 8*rsi + 48], xmm4
	add	rsi, 8
	add	rdi, 2
	jne	.LBB4_476
	jmp	.LBB4_849
.LBB4_608:
	mov	edx, eax
	and	edx, -4
	xor	esi, esi
	xorpd	xmm2, xmm2
	movapd	xmm8, xmmword ptr [rip + .LCPI4_0] # xmm8 = [-0.0E+0,-0.0E+0]
	movapd	xmm9, xmmword ptr [rip + .LCPI4_1] # xmm9 = [1.0E+0,1.0E+0]
.LBB4_609:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm4, xmmword ptr [rcx + 8*rsi]
	movupd	xmm1, xmmword ptr [rcx + 8*rsi + 16]
	movapd	xmm0, xmm4
	cmpunordpd	xmm0, xmm2
	movapd	xmm3, xmm1
	cmpunordpd	xmm3, xmm2
	movapd	xmm7, xmm4
	andpd	xmm7, xmm8
	orpd	xmm7, xmm9
	movapd	xmm6, xmm1
	andpd	xmm6, xmm8
	orpd	xmm6, xmm9
	movapd	xmm5, xmm4
	cmpneqpd	xmm5, xmm2
	andpd	xmm5, xmm7
	movapd	xmm7, xmm1
	cmpneqpd	xmm7, xmm2
	andpd	xmm7, xmm6
	blendvpd	xmm5, xmm4, xmm0
	movapd	xmm0, xmm3
	blendvpd	xmm7, xmm1, xmm0
	cvttpd2dq	xmm0, xmm5
	pshuflw	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3,4,5,6,7]
	cvttpd2dq	xmm1, xmm7
	pshuflw	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3,4,5,6,7]
	movd	dword ptr [r8 + 2*rsi], xmm0
	movd	dword ptr [r8 + 2*rsi + 4], xmm1
	add	rsi, 4
	cmp	rdx, rsi
	jne	.LBB4_609
# %bb.610:
	cmp	rdx, rax
	je	.LBB4_498
.LBB4_611:
	movapd	xmm0, xmmword ptr [rip + .LCPI4_0] # xmm0 = [-0.0E+0,-0.0E+0]
	movsd	xmm1, qword ptr [rip + .LCPI4_2] # xmm1 = mem[0],zero
	xorpd	xmm2, xmm2
.LBB4_612:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm3, qword ptr [rcx + 8*rdx]   # xmm3 = mem[0],zero
	movapd	xmm4, xmm3
	andpd	xmm4, xmm0
	orpd	xmm4, xmm1
	movapd	xmm5, xmm3
	cmpeqsd	xmm5, xmm2
	andnpd	xmm5, xmm4
	movapd	xmm4, xmm3
	cmpunordsd	xmm4, xmm3
	andpd	xmm3, xmm4
	andnpd	xmm4, xmm5
	orpd	xmm4, xmm3
	cvttsd2si	esi, xmm4
	mov	word ptr [r8 + 2*rdx], si
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_612
	jmp	.LBB4_498
.LBB4_613:
	mov	edx, eax
	and	edx, -4
	xor	esi, esi
	xorpd	xmm2, xmm2
	movapd	xmm8, xmmword ptr [rip + .LCPI4_0] # xmm8 = [-0.0E+0,-0.0E+0]
	movapd	xmm9, xmmword ptr [rip + .LCPI4_1] # xmm9 = [1.0E+0,1.0E+0]
.LBB4_614:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm4, xmmword ptr [rcx + 8*rsi]
	movupd	xmm1, xmmword ptr [rcx + 8*rsi + 16]
	movapd	xmm0, xmm4
	cmpunordpd	xmm0, xmm2
	movapd	xmm3, xmm1
	cmpunordpd	xmm3, xmm2
	movapd	xmm7, xmm4
	andpd	xmm7, xmm8
	orpd	xmm7, xmm9
	movapd	xmm6, xmm1
	andpd	xmm6, xmm8
	orpd	xmm6, xmm9
	movapd	xmm5, xmm4
	cmpneqpd	xmm5, xmm2
	andpd	xmm5, xmm7
	movapd	xmm7, xmm1
	cmpneqpd	xmm7, xmm2
	andpd	xmm7, xmm6
	blendvpd	xmm5, xmm4, xmm0
	movapd	xmm0, xmm3
	blendvpd	xmm7, xmm1, xmm0
	cvttpd2dq	xmm0, xmm5
	pshuflw	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3,4,5,6,7]
	cvttpd2dq	xmm1, xmm7
	pshuflw	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3,4,5,6,7]
	movd	dword ptr [r8 + 2*rsi], xmm0
	movd	dword ptr [r8 + 2*rsi + 4], xmm1
	add	rsi, 4
	cmp	rdx, rsi
	jne	.LBB4_614
# %bb.615:
	cmp	rdx, rax
	je	.LBB4_498
.LBB4_616:
	movapd	xmm0, xmmword ptr [rip + .LCPI4_0] # xmm0 = [-0.0E+0,-0.0E+0]
	movsd	xmm1, qword ptr [rip + .LCPI4_2] # xmm1 = mem[0],zero
	xorpd	xmm2, xmm2
.LBB4_617:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm3, qword ptr [rcx + 8*rdx]   # xmm3 = mem[0],zero
	movapd	xmm4, xmm3
	andpd	xmm4, xmm0
	orpd	xmm4, xmm1
	movapd	xmm5, xmm3
	cmpeqsd	xmm5, xmm2
	andnpd	xmm5, xmm4
	movapd	xmm4, xmm3
	cmpunordsd	xmm4, xmm3
	andpd	xmm3, xmm4
	andnpd	xmm4, xmm5
	orpd	xmm4, xmm3
	cvttsd2si	esi, xmm4
	mov	word ptr [r8 + 2*rdx], si
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_617
	jmp	.LBB4_498
.LBB4_618:
	mov	edx, eax
	and	edx, -8
	xor	esi, esi
	xorps	xmm2, xmm2
	movdqa	xmm8, xmmword ptr [rip + .LCPI4_6] # xmm8 = [1,1,1,1]
.LBB4_619:                              # =>This Inner Loop Header: Depth=1
	movups	xmm3, xmmword ptr [rcx + 4*rsi]
	movups	xmm5, xmmword ptr [rcx + 4*rsi + 16]
	movaps	xmm0, xmm3
	cmpordps	xmm0, xmm2
	movaps	xmm1, xmm5
	cmpordps	xmm1, xmm2
	movaps	xmm6, xmm3
	psrad	xmm6, 31
	por	xmm6, xmm8
	movaps	xmm7, xmm5
	psrad	xmm7, 31
	por	xmm7, xmm8
	cvtdq2ps	xmm6, xmm6
	cvtdq2ps	xmm7, xmm7
	movaps	xmm4, xmm3
	cmpneqps	xmm4, xmm2
	andps	xmm4, xmm6
	movaps	xmm6, xmm5
	cmpneqps	xmm6, xmm2
	andps	xmm6, xmm7
	blendvps	xmm3, xmm4, xmm0
	movaps	xmm0, xmm1
	blendvps	xmm5, xmm6, xmm0
	cvttps2dq	xmm0, xmm3
	cvttps2dq	xmm1, xmm5
	packusdw	xmm0, xmm1
	movdqu	xmmword ptr [r8 + 2*rsi], xmm0
	add	rsi, 8
	cmp	rdx, rsi
	jne	.LBB4_619
# %bb.620:
	cmp	rdx, rax
	je	.LBB4_498
.LBB4_621:
	pxor	xmm0, xmm0
.LBB4_622:                              # =>This Inner Loop Header: Depth=1
	movss	xmm1, dword ptr [rcx + 4*rdx]   # xmm1 = mem[0],zero,zero,zero
	ucomiss	xmm1, xmm1
	jp	.LBB4_624
# %bb.623:                              #   in Loop: Header=BB4_622 Depth=1
	movmskps	esi, xmm1
	and	esi, 1
	neg	esi
	or	esi, 1
	xorps	xmm2, xmm2
	cvtsi2ss	xmm2, esi
	cmpeqss	xmm1, xmm0
	andnps	xmm1, xmm2
.LBB4_624:                              #   in Loop: Header=BB4_622 Depth=1
	cvttss2si	esi, xmm1
	mov	word ptr [r8 + 2*rdx], si
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_622
	jmp	.LBB4_498
.LBB4_625:
	mov	edx, eax
	and	edx, -8
	xor	esi, esi
	xorps	xmm2, xmm2
	movdqa	xmm8, xmmword ptr [rip + .LCPI4_6] # xmm8 = [1,1,1,1]
.LBB4_626:                              # =>This Inner Loop Header: Depth=1
	movups	xmm3, xmmword ptr [rcx + 4*rsi]
	movups	xmm5, xmmword ptr [rcx + 4*rsi + 16]
	movaps	xmm0, xmm3
	cmpordps	xmm0, xmm2
	movaps	xmm1, xmm5
	cmpordps	xmm1, xmm2
	movaps	xmm6, xmm3
	psrad	xmm6, 31
	por	xmm6, xmm8
	movaps	xmm7, xmm5
	psrad	xmm7, 31
	por	xmm7, xmm8
	cvtdq2ps	xmm6, xmm6
	cvtdq2ps	xmm7, xmm7
	movaps	xmm4, xmm3
	cmpneqps	xmm4, xmm2
	andps	xmm4, xmm6
	movaps	xmm6, xmm5
	cmpneqps	xmm6, xmm2
	andps	xmm6, xmm7
	blendvps	xmm3, xmm4, xmm0
	movaps	xmm0, xmm1
	blendvps	xmm5, xmm6, xmm0
	cvttps2dq	xmm0, xmm3
	cvttps2dq	xmm1, xmm5
	packssdw	xmm0, xmm1
	movdqu	xmmword ptr [r8 + 2*rsi], xmm0
	add	rsi, 8
	cmp	rdx, rsi
	jne	.LBB4_626
# %bb.627:
	cmp	rdx, rax
	je	.LBB4_498
.LBB4_628:
	pxor	xmm0, xmm0
.LBB4_629:                              # =>This Inner Loop Header: Depth=1
	movss	xmm1, dword ptr [rcx + 4*rdx]   # xmm1 = mem[0],zero,zero,zero
	ucomiss	xmm1, xmm1
	jp	.LBB4_631
# %bb.630:                              #   in Loop: Header=BB4_629 Depth=1
	movmskps	esi, xmm1
	and	esi, 1
	neg	esi
	or	esi, 1
	xorps	xmm2, xmm2
	cvtsi2ss	xmm2, esi
	cmpeqss	xmm1, xmm0
	andnps	xmm1, xmm2
.LBB4_631:                              #   in Loop: Header=BB4_629 Depth=1
	cvttss2si	esi, xmm1
	mov	word ptr [r8 + 2*rdx], si
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_629
	jmp	.LBB4_498
.LBB4_632:
	mov	edx, eax
	and	edx, -4
	xor	esi, esi
	xorpd	xmm2, xmm2
	movapd	xmm8, xmmword ptr [rip + .LCPI4_0] # xmm8 = [-0.0E+0,-0.0E+0]
	movapd	xmm9, xmmword ptr [rip + .LCPI4_1] # xmm9 = [1.0E+0,1.0E+0]
.LBB4_633:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm4, xmmword ptr [rcx + 8*rsi]
	movupd	xmm1, xmmword ptr [rcx + 8*rsi + 16]
	movapd	xmm0, xmm4
	cmpunordpd	xmm0, xmm2
	movapd	xmm3, xmm1
	cmpunordpd	xmm3, xmm2
	movapd	xmm7, xmm4
	andpd	xmm7, xmm8
	orpd	xmm7, xmm9
	movapd	xmm6, xmm1
	andpd	xmm6, xmm8
	orpd	xmm6, xmm9
	movapd	xmm5, xmm4
	cmpneqpd	xmm5, xmm2
	andpd	xmm5, xmm7
	movapd	xmm7, xmm1
	cmpneqpd	xmm7, xmm2
	andpd	xmm7, xmm6
	blendvpd	xmm5, xmm4, xmm0
	movapd	xmm0, xmm3
	blendvpd	xmm7, xmm1, xmm0
	cvttsd2si	rdi, xmm5
	movq	xmm0, rdi
	unpckhpd	xmm5, xmm5                      # xmm5 = xmm5[1,1]
	cvttsd2si	rdi, xmm5
	movq	xmm1, rdi
	punpcklqdq	xmm0, xmm1              # xmm0 = xmm0[0],xmm1[0]
	cvttsd2si	rdi, xmm7
	movq	xmm1, rdi
	unpckhpd	xmm7, xmm7                      # xmm7 = xmm7[1,1]
	cvttsd2si	rdi, xmm7
	movq	xmm3, rdi
	punpcklqdq	xmm1, xmm3              # xmm1 = xmm1[0],xmm3[0]
	movdqu	xmmword ptr [r8 + 8*rsi], xmm0
	movdqu	xmmword ptr [r8 + 8*rsi + 16], xmm1
	add	rsi, 4
	cmp	rdx, rsi
	jne	.LBB4_633
# %bb.634:
	cmp	rdx, rax
	je	.LBB4_498
.LBB4_635:
	movapd	xmm0, xmmword ptr [rip + .LCPI4_0] # xmm0 = [-0.0E+0,-0.0E+0]
	movsd	xmm1, qword ptr [rip + .LCPI4_2] # xmm1 = mem[0],zero
	xorpd	xmm2, xmm2
.LBB4_636:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm3, qword ptr [rcx + 8*rdx]   # xmm3 = mem[0],zero
	movapd	xmm4, xmm3
	andpd	xmm4, xmm0
	orpd	xmm4, xmm1
	movapd	xmm5, xmm3
	cmpeqsd	xmm5, xmm2
	andnpd	xmm5, xmm4
	movapd	xmm4, xmm3
	cmpunordsd	xmm4, xmm3
	andpd	xmm3, xmm4
	andnpd	xmm4, xmm5
	orpd	xmm4, xmm3
	cvttsd2si	rsi, xmm4
	mov	qword ptr [r8 + 8*rdx], rsi
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_636
	jmp	.LBB4_498
.LBB4_637:
	mov	edx, eax
	and	edx, -4
	xor	esi, esi
	xorpd	xmm2, xmm2
	movapd	xmm8, xmmword ptr [rip + .LCPI4_0] # xmm8 = [-0.0E+0,-0.0E+0]
	movapd	xmm9, xmmword ptr [rip + .LCPI4_1] # xmm9 = [1.0E+0,1.0E+0]
.LBB4_638:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm4, xmmword ptr [rcx + 8*rsi]
	movupd	xmm1, xmmword ptr [rcx + 8*rsi + 16]
	movapd	xmm0, xmm4
	cmpunordpd	xmm0, xmm2
	movapd	xmm3, xmm1
	cmpunordpd	xmm3, xmm2
	movapd	xmm7, xmm4
	andpd	xmm7, xmm8
	orpd	xmm7, xmm9
	movapd	xmm6, xmm1
	andpd	xmm6, xmm8
	orpd	xmm6, xmm9
	movapd	xmm5, xmm4
	cmpneqpd	xmm5, xmm2
	andpd	xmm5, xmm7
	movapd	xmm7, xmm1
	cmpneqpd	xmm7, xmm2
	andpd	xmm7, xmm6
	blendvpd	xmm5, xmm4, xmm0
	movapd	xmm0, xmm3
	blendvpd	xmm7, xmm1, xmm0
	cvtpd2ps	xmm0, xmm5
	cvtpd2ps	xmm1, xmm7
	unpcklpd	xmm0, xmm1                      # xmm0 = xmm0[0],xmm1[0]
	movupd	xmmword ptr [r8 + 4*rsi], xmm0
	add	rsi, 4
	cmp	rdx, rsi
	jne	.LBB4_638
# %bb.639:
	cmp	rdx, rax
	je	.LBB4_498
.LBB4_640:
	movapd	xmm0, xmmword ptr [rip + .LCPI4_0] # xmm0 = [-0.0E+0,-0.0E+0]
	movsd	xmm1, qword ptr [rip + .LCPI4_2] # xmm1 = mem[0],zero
	xorpd	xmm2, xmm2
.LBB4_641:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm3, qword ptr [rcx + 8*rdx]   # xmm3 = mem[0],zero
	movapd	xmm4, xmm3
	andpd	xmm4, xmm0
	orpd	xmm4, xmm1
	movapd	xmm5, xmm3
	cmpeqsd	xmm5, xmm2
	andnpd	xmm5, xmm4
	movapd	xmm4, xmm3
	cmpunordsd	xmm4, xmm3
	andpd	xmm3, xmm4
	andnpd	xmm4, xmm5
	orpd	xmm4, xmm3
	xorps	xmm3, xmm3
	cvtsd2ss	xmm3, xmm4
	movss	dword ptr [r8 + 4*rdx], xmm3
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_641
	jmp	.LBB4_498
.LBB4_658:
	mov	edx, eax
	and	edx, -8
	lea	rsi, [rdx - 8]
	mov	r9, rsi
	shr	r9, 3
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_864
# %bb.659:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm0, xmm0
	movdqa	xmm1, xmmword ptr [rip + .LCPI4_16] # xmm1 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0]
.LBB4_660:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm2, xmmword ptr [rcx + 4*rsi]
	movdqu	xmm3, xmmword ptr [rcx + 4*rsi + 16]
	pcmpeqd	xmm2, xmm0
	pandn	xmm2, xmm1
	pcmpeqd	xmm3, xmm0
	pandn	xmm3, xmm1
	movdqu	xmmword ptr [r8 + 4*rsi], xmm2
	movdqu	xmmword ptr [r8 + 4*rsi + 16], xmm3
	movdqu	xmm2, xmmword ptr [rcx + 4*rsi + 32]
	movdqu	xmm3, xmmword ptr [rcx + 4*rsi + 48]
	pcmpeqd	xmm2, xmm0
	pandn	xmm2, xmm1
	pcmpeqd	xmm3, xmm0
	pandn	xmm3, xmm1
	movdqu	xmmword ptr [r8 + 4*rsi + 32], xmm2
	movdqu	xmmword ptr [r8 + 4*rsi + 48], xmm3
	add	rsi, 16
	add	rdi, 2
	jne	.LBB4_660
	jmp	.LBB4_865
.LBB4_666:
	and	edx, -4
	xor	esi, esi
	movss	xmm0, dword ptr [rip + .LCPI4_11] # xmm0 = mem[0],zero,zero,zero
	jmp	.LBB4_668
.LBB4_667:                              #   in Loop: Header=BB4_668 Depth=1
	movss	dword ptr [r8 + 4*rsi + 12], xmm1
	add	rsi, 4
	cmp	rdx, rsi
	je	.LBB4_309
.LBB4_668:                              # =>This Inner Loop Header: Depth=1
	cmp	qword ptr [rcx + 8*rsi], 0
	movapd	xmm1, xmm0
	jne	.LBB4_669
# %bb.672:                              #   in Loop: Header=BB4_668 Depth=1
	xorpd	xmm1, xmm1
	movss	dword ptr [r8 + 4*rsi], xmm1
	cmp	qword ptr [rcx + 8*rsi + 8], 0
	movapd	xmm1, xmm0
	je	.LBB4_673
.LBB4_670:                              #   in Loop: Header=BB4_668 Depth=1
	movss	dword ptr [r8 + 4*rsi + 4], xmm1
	cmp	qword ptr [rcx + 8*rsi + 16], 0
	movapd	xmm1, xmm0
	jne	.LBB4_671
.LBB4_674:                              #   in Loop: Header=BB4_668 Depth=1
	xorpd	xmm1, xmm1
	movss	dword ptr [r8 + 4*rsi + 8], xmm1
	cmp	qword ptr [rcx + 8*rsi + 24], 0
	movapd	xmm1, xmm0
	jne	.LBB4_667
	jmp	.LBB4_675
.LBB4_669:                              #   in Loop: Header=BB4_668 Depth=1
	movss	dword ptr [r8 + 4*rsi], xmm1
	cmp	qword ptr [rcx + 8*rsi + 8], 0
	movapd	xmm1, xmm0
	jne	.LBB4_670
.LBB4_673:                              #   in Loop: Header=BB4_668 Depth=1
	xorpd	xmm1, xmm1
	movss	dword ptr [r8 + 4*rsi + 4], xmm1
	cmp	qword ptr [rcx + 8*rsi + 16], 0
	movapd	xmm1, xmm0
	je	.LBB4_674
.LBB4_671:                              #   in Loop: Header=BB4_668 Depth=1
	movss	dword ptr [r8 + 4*rsi + 8], xmm1
	cmp	qword ptr [rcx + 8*rsi + 24], 0
	movapd	xmm1, xmm0
	jne	.LBB4_667
.LBB4_675:                              #   in Loop: Header=BB4_668 Depth=1
	xorpd	xmm1, xmm1
	jmp	.LBB4_667
.LBB4_676:
	mov	edx, eax
	and	edx, -8
	lea	rsi, [rdx - 8]
	mov	r9, rsi
	shr	r9, 3
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_872
# %bb.677:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm0, xmm0
	pcmpeqd	xmm1, xmm1
	movdqa	xmm2, xmmword ptr [rip + .LCPI4_6] # xmm2 = [1,1,1,1]
.LBB4_678:                              # =>This Inner Loop Header: Depth=1
	movq	xmm3, qword ptr [rcx + 2*rsi]   # xmm3 = mem[0],zero
	movq	xmm4, qword ptr [rcx + 2*rsi + 8] # xmm4 = mem[0],zero
	pcmpeqw	xmm3, xmm0
	pxor	xmm3, xmm1
	pmovzxwd	xmm3, xmm3                      # xmm3 = xmm3[0],zero,xmm3[1],zero,xmm3[2],zero,xmm3[3],zero
	pand	xmm3, xmm2
	cvtdq2ps	xmm3, xmm3
	pcmpeqw	xmm4, xmm0
	pxor	xmm4, xmm1
	pmovzxwd	xmm4, xmm4                      # xmm4 = xmm4[0],zero,xmm4[1],zero,xmm4[2],zero,xmm4[3],zero
	pand	xmm4, xmm2
	cvtdq2ps	xmm4, xmm4
	movups	xmmword ptr [r8 + 4*rsi], xmm3
	movups	xmmword ptr [r8 + 4*rsi + 16], xmm4
	movq	xmm3, qword ptr [rcx + 2*rsi + 16] # xmm3 = mem[0],zero
	movq	xmm4, qword ptr [rcx + 2*rsi + 24] # xmm4 = mem[0],zero
	pcmpeqw	xmm3, xmm0
	pxor	xmm3, xmm1
	pmovzxwd	xmm3, xmm3                      # xmm3 = xmm3[0],zero,xmm3[1],zero,xmm3[2],zero,xmm3[3],zero
	pand	xmm3, xmm2
	cvtdq2ps	xmm3, xmm3
	pcmpeqw	xmm4, xmm0
	pxor	xmm4, xmm1
	pmovzxwd	xmm4, xmm4                      # xmm4 = xmm4[0],zero,xmm4[1],zero,xmm4[2],zero,xmm4[3],zero
	pand	xmm4, xmm2
	cvtdq2ps	xmm4, xmm4
	movups	xmmword ptr [r8 + 4*rsi + 32], xmm3
	movups	xmmword ptr [r8 + 4*rsi + 48], xmm4
	add	rsi, 16
	add	rdi, 2
	jne	.LBB4_678
	jmp	.LBB4_873
.LBB4_679:
	mov	edx, eax
	and	edx, -8
	lea	rsi, [rdx - 8]
	mov	r9, rsi
	shr	r9, 3
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_880
# %bb.680:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm2, xmm2
	pcmpeqd	xmm3, xmm3
	movaps	xmm4, xmmword ptr [rip + .LCPI4_16] # xmm4 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0]
.LBB4_681:                              # =>This Inner Loop Header: Depth=1
	movq	xmm5, qword ptr [rcx + 2*rsi]   # xmm5 = mem[0],zero
	movq	xmm6, qword ptr [rcx + 2*rsi + 8] # xmm6 = mem[0],zero
	movdqa	xmm0, xmm5
	pcmpgtw	xmm0, xmm2
	pmovsxwd	xmm0, xmm0
	movdqa	xmm1, xmm6
	pcmpgtw	xmm1, xmm2
	pmovsxwd	xmm1, xmm1
	pcmpeqw	xmm5, xmm2
	pxor	xmm5, xmm3
	pmovsxwd	xmm5, xmm5
	cvtdq2ps	xmm5, xmm5
	pcmpeqw	xmm6, xmm2
	pxor	xmm6, xmm3
	pmovsxwd	xmm6, xmm6
	cvtdq2ps	xmm6, xmm6
	blendvps	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	blendvps	xmm6, xmm4, xmm0
	movups	xmmword ptr [r8 + 4*rsi], xmm5
	movups	xmmword ptr [r8 + 4*rsi + 16], xmm6
	movq	xmm5, qword ptr [rcx + 2*rsi + 16] # xmm5 = mem[0],zero
	movq	xmm6, qword ptr [rcx + 2*rsi + 24] # xmm6 = mem[0],zero
	movdqa	xmm0, xmm5
	pcmpgtw	xmm0, xmm2
	pmovsxwd	xmm0, xmm0
	movdqa	xmm1, xmm6
	pcmpgtw	xmm1, xmm2
	pmovsxwd	xmm1, xmm1
	pcmpeqw	xmm5, xmm2
	pxor	xmm5, xmm3
	pmovsxwd	xmm5, xmm5
	cvtdq2ps	xmm5, xmm5
	pcmpeqw	xmm6, xmm2
	pxor	xmm6, xmm3
	pmovsxwd	xmm6, xmm6
	cvtdq2ps	xmm6, xmm6
	blendvps	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	blendvps	xmm6, xmm4, xmm0
	movups	xmmword ptr [r8 + 4*rsi + 32], xmm5
	movups	xmmword ptr [r8 + 4*rsi + 48], xmm6
	add	rsi, 16
	add	rdi, 2
	jne	.LBB4_681
	jmp	.LBB4_881
.LBB4_682:
	mov	esi, edx
	and	esi, -2
	xor	eax, eax
	movss	xmm0, dword ptr [rip + .LCPI4_10] # xmm0 = mem[0],zero,zero,zero
	movss	xmm1, dword ptr [rip + .LCPI4_11] # xmm1 = mem[0],zero,zero,zero
	jmp	.LBB4_684
.LBB4_683:                              #   in Loop: Header=BB4_684 Depth=1
	movss	dword ptr [r8 + 4*rax + 4], xmm3
	add	rax, 2
	cmp	rsi, rax
	je	.LBB4_323
.LBB4_684:                              # =>This Inner Loop Header: Depth=1
	cmp	qword ptr [rcx + 8*rax], 0
	movapd	xmm2, xmm0
	jne	.LBB4_685
# %bb.688:                              #   in Loop: Header=BB4_684 Depth=1
	xorpd	xmm2, xmm2
	movapd	xmm3, xmm1
	jle	.LBB4_689
.LBB4_686:                              #   in Loop: Header=BB4_684 Depth=1
	movss	dword ptr [r8 + 4*rax], xmm3
	cmp	qword ptr [rcx + 8*rax + 8], 0
	movapd	xmm2, xmm0
	jne	.LBB4_687
.LBB4_690:                              #   in Loop: Header=BB4_684 Depth=1
	xorpd	xmm2, xmm2
	movapd	xmm3, xmm1
	jg	.LBB4_683
	jmp	.LBB4_691
.LBB4_685:                              #   in Loop: Header=BB4_684 Depth=1
	movapd	xmm3, xmm1
	jg	.LBB4_686
.LBB4_689:                              #   in Loop: Header=BB4_684 Depth=1
	movapd	xmm3, xmm2
	movss	dword ptr [r8 + 4*rax], xmm3
	cmp	qword ptr [rcx + 8*rax + 8], 0
	movapd	xmm2, xmm0
	je	.LBB4_690
.LBB4_687:                              #   in Loop: Header=BB4_684 Depth=1
	movapd	xmm3, xmm1
	jg	.LBB4_683
.LBB4_691:                              #   in Loop: Header=BB4_684 Depth=1
	movapd	xmm3, xmm2
	jmp	.LBB4_683
.LBB4_697:
	mov	edx, eax
	and	edx, -8
	lea	rsi, [rdx - 8]
	mov	r9, rsi
	shr	r9, 3
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_890
# %bb.698:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm2, xmm2
	pcmpeqd	xmm3, xmm3
	movaps	xmm4, xmmword ptr [rip + .LCPI4_16] # xmm4 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0]
.LBB4_699:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm5, xmmword ptr [rcx + 4*rsi]
	movdqu	xmm6, xmmword ptr [rcx + 4*rsi + 16]
	movdqa	xmm0, xmm5
	pcmpgtd	xmm0, xmm2
	movdqa	xmm1, xmm6
	pcmpgtd	xmm1, xmm2
	pcmpeqd	xmm5, xmm2
	pxor	xmm5, xmm3
	cvtdq2ps	xmm5, xmm5
	pcmpeqd	xmm6, xmm2
	pxor	xmm6, xmm3
	cvtdq2ps	xmm6, xmm6
	blendvps	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	blendvps	xmm6, xmm4, xmm0
	movups	xmmword ptr [r8 + 4*rsi], xmm5
	movups	xmmword ptr [r8 + 4*rsi + 16], xmm6
	movdqu	xmm5, xmmword ptr [rcx + 4*rsi + 32]
	movdqu	xmm6, xmmword ptr [rcx + 4*rsi + 48]
	movdqa	xmm0, xmm5
	pcmpgtd	xmm0, xmm2
	movdqa	xmm1, xmm6
	pcmpgtd	xmm1, xmm2
	pcmpeqd	xmm5, xmm2
	pxor	xmm5, xmm3
	cvtdq2ps	xmm5, xmm5
	pcmpeqd	xmm6, xmm2
	pxor	xmm6, xmm3
	cvtdq2ps	xmm6, xmm6
	blendvps	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	blendvps	xmm6, xmm4, xmm0
	movups	xmmword ptr [r8 + 4*rsi + 32], xmm5
	movups	xmmword ptr [r8 + 4*rsi + 48], xmm6
	add	rsi, 16
	add	rdi, 2
	jne	.LBB4_699
	jmp	.LBB4_891
.LBB4_719:
	mov	edx, eax
	and	edx, -4
	xor	esi, esi
	xorpd	xmm2, xmm2
	movapd	xmm8, xmmword ptr [rip + .LCPI4_0] # xmm8 = [-0.0E+0,-0.0E+0]
	movapd	xmm9, xmmword ptr [rip + .LCPI4_1] # xmm9 = [1.0E+0,1.0E+0]
.LBB4_720:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm4, xmmword ptr [rcx + 8*rsi]
	movupd	xmm1, xmmword ptr [rcx + 8*rsi + 16]
	movapd	xmm0, xmm4
	cmpunordpd	xmm0, xmm2
	movapd	xmm3, xmm1
	cmpunordpd	xmm3, xmm2
	movapd	xmm7, xmm4
	andpd	xmm7, xmm8
	orpd	xmm7, xmm9
	movapd	xmm6, xmm1
	andpd	xmm6, xmm8
	orpd	xmm6, xmm9
	movapd	xmm5, xmm4
	cmpneqpd	xmm5, xmm2
	andpd	xmm5, xmm7
	movapd	xmm7, xmm1
	cmpneqpd	xmm7, xmm2
	andpd	xmm7, xmm6
	blendvpd	xmm5, xmm4, xmm0
	movapd	xmm0, xmm3
	blendvpd	xmm7, xmm1, xmm0
	cvttpd2dq	xmm0, xmm5
	cvttpd2dq	xmm1, xmm7
	unpcklpd	xmm0, xmm1                      # xmm0 = xmm0[0],xmm1[0]
	movupd	xmmword ptr [r8 + 4*rsi], xmm0
	add	rsi, 4
	cmp	rdx, rsi
	jne	.LBB4_720
# %bb.721:
	cmp	rdx, rax
	je	.LBB4_498
.LBB4_722:
	movapd	xmm0, xmmword ptr [rip + .LCPI4_0] # xmm0 = [-0.0E+0,-0.0E+0]
	movsd	xmm1, qword ptr [rip + .LCPI4_2] # xmm1 = mem[0],zero
	xorpd	xmm2, xmm2
.LBB4_723:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm3, qword ptr [rcx + 8*rdx]   # xmm3 = mem[0],zero
	movapd	xmm4, xmm3
	andpd	xmm4, xmm0
	orpd	xmm4, xmm1
	movapd	xmm5, xmm3
	cmpeqsd	xmm5, xmm2
	andnpd	xmm5, xmm4
	movapd	xmm4, xmm3
	cmpunordsd	xmm4, xmm3
	andpd	xmm3, xmm4
	andnpd	xmm4, xmm5
	orpd	xmm4, xmm3
	cvttsd2si	esi, xmm4
	mov	dword ptr [r8 + 4*rdx], esi
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_723
	jmp	.LBB4_498
.LBB4_724:
	mov	edx, eax
	and	edx, -8
	xor	esi, esi
	xorps	xmm2, xmm2
	movdqa	xmm8, xmmword ptr [rip + .LCPI4_6] # xmm8 = [1,1,1,1]
.LBB4_725:                              # =>This Inner Loop Header: Depth=1
	movups	xmm3, xmmword ptr [rcx + 4*rsi]
	movups	xmm5, xmmword ptr [rcx + 4*rsi + 16]
	movaps	xmm0, xmm3
	cmpordps	xmm0, xmm2
	movaps	xmm1, xmm5
	cmpordps	xmm1, xmm2
	movaps	xmm6, xmm3
	psrad	xmm6, 31
	por	xmm6, xmm8
	movaps	xmm7, xmm5
	psrad	xmm7, 31
	por	xmm7, xmm8
	cvtdq2ps	xmm6, xmm6
	cvtdq2ps	xmm7, xmm7
	movaps	xmm4, xmm3
	cmpneqps	xmm4, xmm2
	andps	xmm4, xmm6
	movaps	xmm6, xmm5
	cmpneqps	xmm6, xmm2
	andps	xmm6, xmm7
	blendvps	xmm3, xmm4, xmm0
	movaps	xmm0, xmm1
	blendvps	xmm5, xmm6, xmm0
	cvttps2dq	xmm0, xmm3
	cvttps2dq	xmm1, xmm5
	movups	xmmword ptr [r8 + 4*rsi], xmm0
	movups	xmmword ptr [r8 + 4*rsi + 16], xmm1
	add	rsi, 8
	cmp	rdx, rsi
	jne	.LBB4_725
# %bb.726:
	cmp	rdx, rax
	je	.LBB4_498
.LBB4_727:
	xorps	xmm0, xmm0
.LBB4_728:                              # =>This Inner Loop Header: Depth=1
	movss	xmm1, dword ptr [rcx + 4*rdx]   # xmm1 = mem[0],zero,zero,zero
	ucomiss	xmm1, xmm1
	jp	.LBB4_730
# %bb.729:                              #   in Loop: Header=BB4_728 Depth=1
	movmskps	esi, xmm1
	and	esi, 1
	neg	esi
	or	esi, 1
	xorps	xmm2, xmm2
	cvtsi2ss	xmm2, esi
	cmpeqss	xmm1, xmm0
	andnps	xmm1, xmm2
.LBB4_730:                              #   in Loop: Header=BB4_728 Depth=1
	cvttss2si	esi, xmm1
	mov	dword ptr [r8 + 4*rdx], esi
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_728
	jmp	.LBB4_498
.LBB4_731:
	xor	esi, esi
.LBB4_732:
	test	r9b, 1
	je	.LBB4_734
# %bb.733:
	movdqu	xmm0, xmmword ptr [rcx + 8*rsi]
	movdqu	xmm1, xmmword ptr [rcx + 8*rsi + 16]
	pxor	xmm2, xmm2
	pcmpeqq	xmm0, xmm2
	pcmpeqd	xmm3, xmm3
	pxor	xmm0, xmm3
	packssdw	xmm0, xmm0
	packssdw	xmm0, xmm0
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_14] # xmm4 = <1,1,u,u,u,u,u,u>
	pand	xmm0, xmm4
	pcmpeqq	xmm1, xmm2
	pxor	xmm1, xmm3
	packssdw	xmm1, xmm1
	packssdw	xmm1, xmm1
	pand	xmm1, xmm4
	movd	dword ptr [r8 + 2*rsi], xmm0
	movd	dword ptr [r8 + 2*rsi + 4], xmm1
.LBB4_734:
	cmp	rdx, rax
	je	.LBB4_498
.LBB4_735:                              # =>This Inner Loop Header: Depth=1
	xor	esi, esi
	cmp	qword ptr [rcx + 8*rdx], 0
	setne	sil
	mov	word ptr [r8 + 2*rdx], si
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_735
	jmp	.LBB4_498
.LBB4_736:
	xor	esi, esi
.LBB4_737:
	test	r9b, 1
	je	.LBB4_739
# %bb.738:
	movdqu	xmm2, xmmword ptr [rcx + 4*rsi]
	movdqu	xmm3, xmmword ptr [rcx + 4*rsi + 16]
	pxor	xmm4, xmm4
	movdqa	xmm0, xmm2
	pcmpgtd	xmm0, xmm4
	packssdw	xmm0, xmm0
	movdqa	xmm1, xmm3
	pcmpgtd	xmm1, xmm4
	packssdw	xmm1, xmm1
	pcmpeqd	xmm2, xmm4
	pcmpeqd	xmm5, xmm5
	pxor	xmm2, xmm5
	packssdw	xmm2, xmm2
	pcmpeqd	xmm3, xmm4
	pxor	xmm3, xmm5
	packssdw	xmm3, xmm3
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_17] # xmm4 = <1,1,1,1,u,u,u,u>
	pblendvb	xmm2, xmm4, xmm0
	movdqa	xmm0, xmm1
	pblendvb	xmm3, xmm4, xmm0
	punpcklqdq	xmm2, xmm3              # xmm2 = xmm2[0],xmm3[0]
	movdqu	xmmword ptr [r8 + 2*rsi], xmm2
.LBB4_739:
	cmp	rdx, r10
	je	.LBB4_498
.LBB4_740:
	mov	esi, 1
.LBB4_741:                              # =>This Inner Loop Header: Depth=1
	mov	edi, dword ptr [rcx + 4*rdx]
	xor	eax, eax
	test	edi, edi
	setne	al
	neg	eax
	test	edi, edi
	cmovg	eax, esi
	mov	word ptr [r8 + 2*rdx], ax
	add	rdx, 1
	cmp	r10, rdx
	jne	.LBB4_741
	jmp	.LBB4_498
.LBB4_742:
	xor	esi, esi
.LBB4_743:
	test	r9b, 1
	je	.LBB4_745
# %bb.744:
	movq	xmm2, qword ptr [rcx + 4*rsi]   # xmm2 = mem[0],zero
	movq	xmm3, qword ptr [rcx + 4*rsi + 8] # xmm3 = mem[0],zero
	xorpd	xmm4, xmm4
	movdqa	xmm0, xmm2
	pcmpgtd	xmm0, xmm4
	pmovsxdq	xmm0, xmm0
	movdqa	xmm1, xmm3
	pcmpgtd	xmm1, xmm4
	pmovsxdq	xmm1, xmm1
	pcmpeqd	xmm2, xmm4
	pcmpeqd	xmm5, xmm5
	pxor	xmm2, xmm5
	pmovsxdq	xmm2, xmm2
	pcmpeqd	xmm3, xmm4
	pxor	xmm3, xmm5
	pmovsxdq	xmm3, xmm3
	movapd	xmm4, xmmword ptr [rip + .LCPI4_13] # xmm4 = [1,1]
	blendvpd	xmm2, xmm4, xmm0
	movdqa	xmm0, xmm1
	blendvpd	xmm3, xmm4, xmm0
	movupd	xmmword ptr [r8 + 8*rsi], xmm2
	movupd	xmmword ptr [r8 + 8*rsi + 16], xmm3
.LBB4_745:
	cmp	rdx, r10
	je	.LBB4_498
.LBB4_746:
	mov	esi, 1
.LBB4_747:                              # =>This Inner Loop Header: Depth=1
	mov	edi, dword ptr [rcx + 4*rdx]
	xor	eax, eax
	test	edi, edi
	setne	al
	neg	rax
	test	edi, edi
	cmovg	rax, rsi
	mov	qword ptr [r8 + 8*rdx], rax
	add	rdx, 1
	cmp	r10, rdx
	jne	.LBB4_747
	jmp	.LBB4_498
.LBB4_748:
	xor	esi, esi
.LBB4_749:
	test	r9b, 1
	je	.LBB4_751
# %bb.750:
	movdqu	xmm0, xmmword ptr [rcx + 8*rsi]
	movdqu	xmm1, xmmword ptr [rcx + 8*rsi + 16]
	pxor	xmm2, xmm2
	pcmpeqq	xmm0, xmm2
	pshufd	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3]
	movdqa	xmm3, xmmword ptr [rip + .LCPI4_5] # xmm3 = <1,1,u,u>
	pandn	xmm0, xmm3
	pcmpeqq	xmm1, xmm2
	pshufd	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3]
	pandn	xmm1, xmm3
	punpcklqdq	xmm0, xmm1              # xmm0 = xmm0[0],xmm1[0]
	movdqu	xmmword ptr [r8 + 4*rsi], xmm0
.LBB4_751:
	cmp	rdx, rax
	je	.LBB4_498
.LBB4_752:                              # =>This Inner Loop Header: Depth=1
	xor	esi, esi
	cmp	qword ptr [rcx + 8*rdx], 0
	setne	sil
	mov	dword ptr [r8 + 4*rdx], esi
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_752
	jmp	.LBB4_498
.LBB4_753:
	xor	esi, esi
.LBB4_754:
	test	r9b, 1
	je	.LBB4_756
# %bb.755:
	movq	xmm0, qword ptr [rcx + 2*rsi]   # xmm0 = mem[0],zero
	movq	xmm1, qword ptr [rcx + 2*rsi + 8] # xmm1 = mem[0],zero
	pxor	xmm2, xmm2
	pcmpeqw	xmm0, xmm2
	pcmpeqd	xmm3, xmm3
	pxor	xmm0, xmm3
	pmovzxwd	xmm0, xmm0                      # xmm0 = xmm0[0],zero,xmm0[1],zero,xmm0[2],zero,xmm0[3],zero
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_6] # xmm4 = [1,1,1,1]
	pand	xmm0, xmm4
	pcmpeqw	xmm1, xmm2
	pxor	xmm1, xmm3
	pmovzxwd	xmm1, xmm1                      # xmm1 = xmm1[0],zero,xmm1[1],zero,xmm1[2],zero,xmm1[3],zero
	pand	xmm1, xmm4
	movdqu	xmmword ptr [r8 + 4*rsi], xmm0
	movdqu	xmmword ptr [r8 + 4*rsi + 16], xmm1
.LBB4_756:
	cmp	rdx, rax
	je	.LBB4_498
.LBB4_757:                              # =>This Inner Loop Header: Depth=1
	xor	esi, esi
	cmp	word ptr [rcx + 2*rdx], 0
	setne	sil
	mov	dword ptr [r8 + 4*rdx], esi
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_757
	jmp	.LBB4_498
.LBB4_758:
	xor	esi, esi
.LBB4_759:
	test	r9b, 1
	je	.LBB4_761
# %bb.760:
	movq	xmm2, qword ptr [rcx + 2*rsi]   # xmm2 = mem[0],zero
	movq	xmm3, qword ptr [rcx + 2*rsi + 8] # xmm3 = mem[0],zero
	xorps	xmm4, xmm4
	movdqa	xmm0, xmm2
	pcmpgtw	xmm0, xmm4
	pmovsxwd	xmm0, xmm0
	movdqa	xmm1, xmm3
	pcmpgtw	xmm1, xmm4
	pmovsxwd	xmm1, xmm1
	pcmpeqw	xmm2, xmm4
	pcmpeqd	xmm5, xmm5
	pxor	xmm2, xmm5
	pmovsxwd	xmm2, xmm2
	pcmpeqw	xmm3, xmm4
	pxor	xmm3, xmm5
	pmovsxwd	xmm3, xmm3
	movaps	xmm4, xmmword ptr [rip + .LCPI4_6] # xmm4 = [1,1,1,1]
	blendvps	xmm2, xmm4, xmm0
	movdqa	xmm0, xmm1
	blendvps	xmm3, xmm4, xmm0
	movups	xmmword ptr [r8 + 4*rsi], xmm2
	movups	xmmword ptr [r8 + 4*rsi + 16], xmm3
.LBB4_761:
	cmp	rdx, r10
	je	.LBB4_498
.LBB4_762:
	mov	esi, 1
.LBB4_763:                              # =>This Inner Loop Header: Depth=1
	movzx	edi, word ptr [rcx + 2*rdx]
	xor	eax, eax
	test	di, di
	setne	al
	neg	eax
	test	di, di
	cmovg	eax, esi
	mov	dword ptr [r8 + 4*rdx], eax
	add	rdx, 1
	cmp	r10, rdx
	jne	.LBB4_763
	jmp	.LBB4_498
.LBB4_764:
	xor	esi, esi
.LBB4_765:
	test	r9b, 1
	je	.LBB4_767
# %bb.766:
	movdqu	xmm2, xmmword ptr [rcx + 8*rsi]
	movdqu	xmm3, xmmword ptr [rcx + 8*rsi + 16]
	xorps	xmm4, xmm4
	movdqa	xmm0, xmm2
	pcmpgtq	xmm0, xmm4
	pshufd	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3]
	movdqa	xmm1, xmm3
	pcmpgtq	xmm1, xmm4
	pshufd	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3]
	pcmpeqq	xmm2, xmm4
	pshufd	xmm2, xmm2, 232                 # xmm2 = xmm2[0,2,2,3]
	pcmpeqd	xmm5, xmm5
	pxor	xmm2, xmm5
	pcmpeqq	xmm3, xmm4
	pshufd	xmm3, xmm3, 232                 # xmm3 = xmm3[0,2,2,3]
	pxor	xmm3, xmm5
	movaps	xmm4, xmmword ptr [rip + .LCPI4_5] # xmm4 = <1,1,u,u>
	blendvps	xmm2, xmm4, xmm0
	movdqa	xmm0, xmm1
	blendvps	xmm3, xmm4, xmm0
	movlhps	xmm2, xmm3                      # xmm2 = xmm2[0],xmm3[0]
	movups	xmmword ptr [r8 + 4*rsi], xmm2
.LBB4_767:
	cmp	rdx, r10
	je	.LBB4_498
.LBB4_768:
	mov	esi, 1
.LBB4_769:                              # =>This Inner Loop Header: Depth=1
	mov	rdi, qword ptr [rcx + 8*rdx]
	xor	eax, eax
	test	rdi, rdi
	setne	al
	neg	eax
	test	rdi, rdi
	cmovg	eax, esi
	mov	dword ptr [r8 + 4*rdx], eax
	add	rdx, 1
	cmp	r10, rdx
	jne	.LBB4_769
	jmp	.LBB4_498
.LBB4_770:
	xor	esi, esi
.LBB4_771:
	test	r9b, 1
	je	.LBB4_773
# %bb.772:
	movdqu	xmm0, xmmword ptr [rcx + 4*rsi]
	movdqu	xmm1, xmmword ptr [rcx + 4*rsi + 16]
	pxor	xmm2, xmm2
	pcmpeqd	xmm0, xmm2
	pcmpeqd	xmm3, xmm3
	pxor	xmm0, xmm3
	packssdw	xmm0, xmm0
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_17] # xmm4 = <1,1,1,1,u,u,u,u>
	pand	xmm0, xmm4
	pcmpeqd	xmm1, xmm2
	pxor	xmm1, xmm3
	packssdw	xmm1, xmm1
	pand	xmm1, xmm4
	punpcklqdq	xmm0, xmm1              # xmm0 = xmm0[0],xmm1[0]
	movdqu	xmmword ptr [r8 + 2*rsi], xmm0
.LBB4_773:
	cmp	rdx, rax
	je	.LBB4_498
.LBB4_774:                              # =>This Inner Loop Header: Depth=1
	xor	esi, esi
	cmp	dword ptr [rcx + 4*rdx], 0
	setne	sil
	mov	word ptr [r8 + 2*rdx], si
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_774
	jmp	.LBB4_498
.LBB4_775:
	xor	esi, esi
.LBB4_776:
	test	r9b, 1
	je	.LBB4_778
# %bb.777:
	movdqu	xmm2, xmmword ptr [rcx + 8*rsi]
	movdqu	xmm3, xmmword ptr [rcx + 8*rsi + 16]
	pxor	xmm4, xmm4
	movdqa	xmm0, xmm2
	pcmpgtq	xmm0, xmm4
	packssdw	xmm0, xmm0
	packssdw	xmm0, xmm0
	movdqa	xmm1, xmm3
	pcmpgtq	xmm1, xmm4
	packssdw	xmm1, xmm1
	packssdw	xmm1, xmm1
	pcmpeqq	xmm2, xmm4
	pcmpeqd	xmm5, xmm5
	pxor	xmm2, xmm5
	packssdw	xmm2, xmm2
	packssdw	xmm2, xmm2
	pcmpeqq	xmm3, xmm4
	pxor	xmm3, xmm5
	packssdw	xmm3, xmm3
	packssdw	xmm3, xmm3
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_14] # xmm4 = <1,1,u,u,u,u,u,u>
	pblendvb	xmm2, xmm4, xmm0
	movdqa	xmm0, xmm1
	pblendvb	xmm3, xmm4, xmm0
	movd	dword ptr [r8 + 2*rsi], xmm2
	movd	dword ptr [r8 + 2*rsi + 4], xmm3
.LBB4_778:
	cmp	rdx, r10
	je	.LBB4_498
.LBB4_779:
	mov	esi, 1
.LBB4_780:                              # =>This Inner Loop Header: Depth=1
	mov	rdi, qword ptr [rcx + 8*rdx]
	xor	eax, eax
	test	rdi, rdi
	setne	al
	neg	eax
	test	rdi, rdi
	cmovg	eax, esi
	mov	word ptr [r8 + 2*rdx], ax
	add	rdx, 1
	cmp	r10, rdx
	jne	.LBB4_780
	jmp	.LBB4_498
.LBB4_781:
	xor	esi, esi
.LBB4_782:
	test	r9b, 1
	je	.LBB4_784
# %bb.783:
	movq	xmm0, qword ptr [rcx + 4*rsi]   # xmm0 = mem[0],zero
	movq	xmm1, qword ptr [rcx + 4*rsi + 8] # xmm1 = mem[0],zero
	pxor	xmm2, xmm2
	pcmpeqd	xmm0, xmm2
	pcmpeqd	xmm3, xmm3
	pxor	xmm0, xmm3
	pmovzxdq	xmm0, xmm0                      # xmm0 = xmm0[0],zero,xmm0[1],zero
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_13] # xmm4 = [1,1]
	pand	xmm0, xmm4
	pcmpeqd	xmm1, xmm2
	pxor	xmm1, xmm3
	pmovzxdq	xmm1, xmm1                      # xmm1 = xmm1[0],zero,xmm1[1],zero
	pand	xmm1, xmm4
	movdqu	xmmword ptr [r8 + 8*rsi], xmm0
	movdqu	xmmword ptr [r8 + 8*rsi + 16], xmm1
.LBB4_784:
	cmp	rdx, rax
	je	.LBB4_498
.LBB4_785:                              # =>This Inner Loop Header: Depth=1
	xor	esi, esi
	cmp	dword ptr [rcx + 4*rdx], 0
	setne	sil
	mov	qword ptr [r8 + 8*rdx], rsi
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_785
	jmp	.LBB4_498
.LBB4_786:
	xor	esi, esi
.LBB4_787:
	test	r9b, 1
	je	.LBB4_789
# %bb.788:
	movd	xmm0, dword ptr [rcx + 2*rsi]   # xmm0 = mem[0],zero,zero,zero
	movd	xmm1, dword ptr [rcx + 2*rsi + 4] # xmm1 = mem[0],zero,zero,zero
	pxor	xmm2, xmm2
	pcmpeqw	xmm0, xmm2
	pcmpeqd	xmm3, xmm3
	pxor	xmm0, xmm3
	pmovzxwq	xmm0, xmm0                      # xmm0 = xmm0[0],zero,zero,zero,xmm0[1],zero,zero,zero
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_13] # xmm4 = [1,1]
	pand	xmm0, xmm4
	pcmpeqw	xmm1, xmm2
	pxor	xmm1, xmm3
	pmovzxwq	xmm1, xmm1                      # xmm1 = xmm1[0],zero,zero,zero,xmm1[1],zero,zero,zero
	pand	xmm1, xmm4
	movdqu	xmmword ptr [r8 + 8*rsi], xmm0
	movdqu	xmmword ptr [r8 + 8*rsi + 16], xmm1
.LBB4_789:
	cmp	rdx, rax
	je	.LBB4_498
.LBB4_790:                              # =>This Inner Loop Header: Depth=1
	xor	esi, esi
	cmp	word ptr [rcx + 2*rdx], 0
	setne	sil
	mov	qword ptr [r8 + 8*rdx], rsi
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_790
	jmp	.LBB4_498
.LBB4_791:
	xor	esi, esi
.LBB4_792:
	test	r9b, 1
	je	.LBB4_794
# %bb.793:
	movd	xmm2, dword ptr [rcx + 2*rsi]   # xmm2 = mem[0],zero,zero,zero
	movd	xmm3, dword ptr [rcx + 2*rsi + 4] # xmm3 = mem[0],zero,zero,zero
	xorpd	xmm4, xmm4
	movdqa	xmm0, xmm2
	pcmpgtw	xmm0, xmm4
	pmovsxwq	xmm0, xmm0
	movdqa	xmm1, xmm3
	pcmpgtw	xmm1, xmm4
	pmovsxwq	xmm1, xmm1
	pcmpeqw	xmm2, xmm4
	pcmpeqd	xmm5, xmm5
	pxor	xmm2, xmm5
	pmovsxwq	xmm2, xmm2
	pcmpeqw	xmm3, xmm4
	pxor	xmm3, xmm5
	pmovsxwq	xmm3, xmm3
	movapd	xmm4, xmmword ptr [rip + .LCPI4_13] # xmm4 = [1,1]
	blendvpd	xmm2, xmm4, xmm0
	movdqa	xmm0, xmm1
	blendvpd	xmm3, xmm4, xmm0
	movupd	xmmword ptr [r8 + 8*rsi], xmm2
	movupd	xmmword ptr [r8 + 8*rsi + 16], xmm3
.LBB4_794:
	cmp	rdx, r10
	je	.LBB4_498
.LBB4_795:
	mov	esi, 1
.LBB4_796:                              # =>This Inner Loop Header: Depth=1
	movzx	edi, word ptr [rcx + 2*rdx]
	xor	eax, eax
	test	di, di
	setne	al
	neg	rax
	test	di, di
	cmovg	rax, rsi
	mov	qword ptr [r8 + 8*rdx], rax
	add	rdx, 1
	cmp	r10, rdx
	jne	.LBB4_796
	jmp	.LBB4_498
.LBB4_490:
	mov	edx, eax
	and	edx, -4
	xor	esi, esi
	xorpd	xmm2, xmm2
	movapd	xmm8, xmmword ptr [rip + .LCPI4_0] # xmm8 = [-0.0E+0,-0.0E+0]
	movapd	xmm9, xmmword ptr [rip + .LCPI4_1] # xmm9 = [1.0E+0,1.0E+0]
.LBB4_491:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm4, xmmword ptr [rcx + 8*rsi]
	movupd	xmm1, xmmword ptr [rcx + 8*rsi + 16]
	movapd	xmm0, xmm4
	cmpunordpd	xmm0, xmm2
	movapd	xmm3, xmm1
	cmpunordpd	xmm3, xmm2
	movapd	xmm7, xmm4
	andpd	xmm7, xmm8
	orpd	xmm7, xmm9
	movapd	xmm6, xmm1
	andpd	xmm6, xmm8
	orpd	xmm6, xmm9
	movapd	xmm5, xmm4
	cmpneqpd	xmm5, xmm2
	andpd	xmm5, xmm7
	movapd	xmm7, xmm1
	cmpneqpd	xmm7, xmm2
	andpd	xmm7, xmm6
	blendvpd	xmm5, xmm4, xmm0
	movapd	xmm0, xmm3
	blendvpd	xmm7, xmm1, xmm0
	movupd	xmmword ptr [r8 + 8*rsi], xmm5
	movupd	xmmword ptr [r8 + 8*rsi + 16], xmm7
	add	rsi, 4
	cmp	rdx, rsi
	jne	.LBB4_491
# %bb.492:
	cmp	rdx, rax
	je	.LBB4_498
	jmp	.LBB4_493
.LBB4_588:
	mov	edx, eax
	and	edx, -4
	xor	esi, esi
	xorpd	xmm2, xmm2
	movapd	xmm8, xmmword ptr [rip + .LCPI4_0] # xmm8 = [-0.0E+0,-0.0E+0]
	movapd	xmm9, xmmword ptr [rip + .LCPI4_1] # xmm9 = [1.0E+0,1.0E+0]
	movdqa	xmm10, xmmword ptr [rip + .LCPI4_4] # xmm10 = <0,4,u,u,u,u,u,u,u,u,u,u,u,u,u,u>
.LBB4_589:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm5, xmmword ptr [rcx + 8*rsi]
	movupd	xmm1, xmmword ptr [rcx + 8*rsi + 16]
	movapd	xmm0, xmm5
	cmpunordpd	xmm0, xmm2
	movapd	xmm4, xmm1
	cmpunordpd	xmm4, xmm2
	movapd	xmm6, xmm5
	andpd	xmm6, xmm8
	orpd	xmm6, xmm9
	movapd	xmm7, xmm1
	andpd	xmm7, xmm8
	orpd	xmm7, xmm9
	movapd	xmm3, xmm5
	cmpneqpd	xmm3, xmm2
	andpd	xmm3, xmm6
	movapd	xmm6, xmm1
	cmpneqpd	xmm6, xmm2
	andpd	xmm6, xmm7
	blendvpd	xmm3, xmm5, xmm0
	movapd	xmm0, xmm4
	blendvpd	xmm6, xmm1, xmm0
	cvttpd2dq	xmm0, xmm3
	cvttpd2dq	xmm1, xmm6
	pshufb	xmm0, xmm10
	pextrw	word ptr [r8 + rsi], xmm0, 0
	pshufb	xmm1, xmm10
	pextrw	word ptr [r8 + rsi + 2], xmm1, 0
	add	rsi, 4
	cmp	rdx, rsi
	jne	.LBB4_589
# %bb.590:
	cmp	rdx, rax
	je	.LBB4_498
	jmp	.LBB4_591
.LBB4_598:
	mov	edx, eax
	and	edx, -8
	xor	esi, esi
	xorps	xmm2, xmm2
	movdqa	xmm8, xmmword ptr [rip + .LCPI4_6] # xmm8 = [1,1,1,1]
.LBB4_599:                              # =>This Inner Loop Header: Depth=1
	movups	xmm3, xmmword ptr [rcx + 4*rsi]
	movups	xmm4, xmmword ptr [rcx + 4*rsi + 16]
	movaps	xmm0, xmm3
	cmpordps	xmm0, xmm2
	movaps	xmm1, xmm4
	cmpordps	xmm1, xmm2
	movaps	xmm6, xmm3
	psrad	xmm6, 31
	por	xmm6, xmm8
	movaps	xmm7, xmm4
	psrad	xmm7, 31
	por	xmm7, xmm8
	cvtdq2ps	xmm6, xmm6
	cvtdq2ps	xmm7, xmm7
	movaps	xmm5, xmm3
	cmpneqps	xmm5, xmm2
	andps	xmm5, xmm6
	movaps	xmm6, xmm4
	cmpneqps	xmm6, xmm2
	andps	xmm6, xmm7
	blendvps	xmm3, xmm5, xmm0
	movaps	xmm0, xmm1
	blendvps	xmm4, xmm6, xmm0
	cvttps2dq	xmm0, xmm3
	packssdw	xmm0, xmm0
	packsswb	xmm0, xmm0
	cvttps2dq	xmm1, xmm4
	packssdw	xmm1, xmm1
	packsswb	xmm1, xmm1
	movd	dword ptr [r8 + rsi], xmm0
	movd	dword ptr [r8 + rsi + 4], xmm1
	add	rsi, 8
	cmp	rdx, rsi
	jne	.LBB4_599
# %bb.600:
	cmp	rdx, rax
	je	.LBB4_498
	jmp	.LBB4_601
.LBB4_644:
	mov	edx, eax
	and	edx, -8
	xor	esi, esi
	xorps	xmm2, xmm2
	movdqa	xmm8, xmmword ptr [rip + .LCPI4_6] # xmm8 = [1,1,1,1]
.LBB4_645:                              # =>This Inner Loop Header: Depth=1
	movups	xmm3, xmmword ptr [rcx + 4*rsi]
	movups	xmm5, xmmword ptr [rcx + 4*rsi + 16]
	movaps	xmm0, xmm3
	cmpordps	xmm0, xmm2
	movaps	xmm1, xmm5
	cmpordps	xmm1, xmm2
	movaps	xmm6, xmm3
	psrad	xmm6, 31
	por	xmm6, xmm8
	movaps	xmm7, xmm5
	psrad	xmm7, 31
	por	xmm7, xmm8
	cvtdq2ps	xmm6, xmm6
	cvtdq2ps	xmm7, xmm7
	movaps	xmm4, xmm3
	cmpneqps	xmm4, xmm2
	andps	xmm4, xmm6
	movaps	xmm6, xmm5
	cmpneqps	xmm6, xmm2
	andps	xmm6, xmm7
	blendvps	xmm3, xmm4, xmm0
	movaps	xmm0, xmm1
	blendvps	xmm5, xmm6, xmm0
	movups	xmmword ptr [r8 + 4*rsi], xmm3
	movups	xmmword ptr [r8 + 4*rsi + 16], xmm5
	add	rsi, 8
	cmp	rdx, rsi
	jne	.LBB4_645
# %bb.646:
	cmp	rdx, rax
	je	.LBB4_498
	jmp	.LBB4_647
.LBB4_663:
	mov	edx, eax
	and	edx, -8
	lea	rsi, [rdx - 8]
	mov	r9, rsi
	shr	r9, 3
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_1028
# %bb.664:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm2, xmm2
	pcmpeqd	xmm3, xmm3
	movaps	xmm4, xmmword ptr [rip + .LCPI4_16] # xmm4 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0]
.LBB4_665:                              # =>This Inner Loop Header: Depth=1
	movd	xmm5, dword ptr [rcx + rsi]     # xmm5 = mem[0],zero,zero,zero
	movd	xmm6, dword ptr [rcx + rsi + 4] # xmm6 = mem[0],zero,zero,zero
	movdqa	xmm0, xmm5
	pcmpgtb	xmm0, xmm2
	pmovsxbd	xmm0, xmm0
	movdqa	xmm1, xmm6
	pcmpgtb	xmm1, xmm2
	pmovsxbd	xmm1, xmm1
	pcmpeqb	xmm5, xmm2
	pxor	xmm5, xmm3
	pmovsxbd	xmm5, xmm5
	cvtdq2ps	xmm5, xmm5
	pcmpeqb	xmm6, xmm2
	pxor	xmm6, xmm3
	pmovsxbd	xmm6, xmm6
	cvtdq2ps	xmm6, xmm6
	blendvps	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	blendvps	xmm6, xmm4, xmm0
	movups	xmmword ptr [r8 + 4*rsi], xmm5
	movups	xmmword ptr [r8 + 4*rsi + 16], xmm6
	movd	xmm5, dword ptr [rcx + rsi + 8] # xmm5 = mem[0],zero,zero,zero
	movd	xmm6, dword ptr [rcx + rsi + 12] # xmm6 = mem[0],zero,zero,zero
	movdqa	xmm0, xmm5
	pcmpgtb	xmm0, xmm2
	pmovsxbd	xmm0, xmm0
	movdqa	xmm1, xmm6
	pcmpgtb	xmm1, xmm2
	pmovsxbd	xmm1, xmm1
	pcmpeqb	xmm5, xmm2
	pxor	xmm5, xmm3
	pmovsxbd	xmm5, xmm5
	cvtdq2ps	xmm5, xmm5
	pcmpeqb	xmm6, xmm2
	pxor	xmm6, xmm3
	pmovsxbd	xmm6, xmm6
	cvtdq2ps	xmm6, xmm6
	blendvps	xmm5, xmm4, xmm0
	movdqa	xmm0, xmm1
	blendvps	xmm6, xmm4, xmm0
	movups	xmmword ptr [r8 + 4*rsi + 32], xmm5
	movups	xmmword ptr [r8 + 4*rsi + 48], xmm6
	add	rsi, 16
	add	rdi, 2
	jne	.LBB4_665
	jmp	.LBB4_1029
.LBB4_804:
	movss	xmm0, dword ptr [rip + .LCPI4_10] # xmm0 = mem[0],zero,zero,zero
.LBB4_805:
	jle	.LBB4_807
# %bb.806:
	movss	xmm0, dword ptr [rip + .LCPI4_11] # xmm0 = mem[0],zero,zero,zero
.LBB4_807:
	movss	dword ptr [r8 + 4*rax], xmm0
	jmp	.LBB4_498
.LBB4_694:
	mov	edx, eax
	and	edx, -8
	lea	rsi, [rdx - 8]
	mov	r9, rsi
	shr	r9, 3
	add	r9, 1
	test	rsi, rsi
	je	.LBB4_1050
# %bb.695:
	mov	rdi, r9
	and	rdi, -2
	neg	rdi
	xor	esi, esi
	pxor	xmm0, xmm0
	pcmpeqd	xmm1, xmm1
	movdqa	xmm2, xmmword ptr [rip + .LCPI4_6] # xmm2 = [1,1,1,1]
.LBB4_696:                              # =>This Inner Loop Header: Depth=1
	movd	xmm3, dword ptr [rcx + rsi]     # xmm3 = mem[0],zero,zero,zero
	movd	xmm4, dword ptr [rcx + rsi + 4] # xmm4 = mem[0],zero,zero,zero
	pcmpeqb	xmm3, xmm0
	pxor	xmm3, xmm1
	pmovzxbd	xmm3, xmm3                      # xmm3 = xmm3[0],zero,zero,zero,xmm3[1],zero,zero,zero,xmm3[2],zero,zero,zero,xmm3[3],zero,zero,zero
	pand	xmm3, xmm2
	cvtdq2ps	xmm3, xmm3
	pcmpeqb	xmm4, xmm0
	pxor	xmm4, xmm1
	pmovzxbd	xmm4, xmm4                      # xmm4 = xmm4[0],zero,zero,zero,xmm4[1],zero,zero,zero,xmm4[2],zero,zero,zero,xmm4[3],zero,zero,zero
	pand	xmm4, xmm2
	cvtdq2ps	xmm4, xmm4
	movups	xmmword ptr [r8 + 4*rsi], xmm3
	movups	xmmword ptr [r8 + 4*rsi + 16], xmm4
	movd	xmm3, dword ptr [rcx + rsi + 8] # xmm3 = mem[0],zero,zero,zero
	movd	xmm4, dword ptr [rcx + rsi + 12] # xmm4 = mem[0],zero,zero,zero
	pcmpeqb	xmm3, xmm0
	pxor	xmm3, xmm1
	pmovzxbd	xmm3, xmm3                      # xmm3 = xmm3[0],zero,zero,zero,xmm3[1],zero,zero,zero,xmm3[2],zero,zero,zero,xmm3[3],zero,zero,zero
	pand	xmm3, xmm2
	cvtdq2ps	xmm3, xmm3
	pcmpeqb	xmm4, xmm0
	pxor	xmm4, xmm1
	pmovzxbd	xmm4, xmm4                      # xmm4 = xmm4[0],zero,zero,zero,xmm4[1],zero,zero,zero,xmm4[2],zero,zero,zero,xmm4[3],zero,zero,zero
	pand	xmm4, xmm2
	cvtdq2ps	xmm4, xmm4
	movups	xmmword ptr [r8 + 4*rsi + 32], xmm3
	movups	xmmword ptr [r8 + 4*rsi + 48], xmm4
	add	rsi, 16
	add	rdi, 2
	jne	.LBB4_696
	jmp	.LBB4_1051
.LBB4_702:
	mov	edx, eax
	and	edx, -4
	xor	esi, esi
	xorpd	xmm2, xmm2
	movapd	xmm8, xmmword ptr [rip + .LCPI4_0] # xmm8 = [-0.0E+0,-0.0E+0]
	movapd	xmm9, xmmword ptr [rip + .LCPI4_1] # xmm9 = [1.0E+0,1.0E+0]
	movdqa	xmm10, xmmword ptr [rip + .LCPI4_4] # xmm10 = <0,4,u,u,u,u,u,u,u,u,u,u,u,u,u,u>
.LBB4_703:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm5, xmmword ptr [rcx + 8*rsi]
	movupd	xmm1, xmmword ptr [rcx + 8*rsi + 16]
	movapd	xmm0, xmm5
	cmpunordpd	xmm0, xmm2
	movapd	xmm4, xmm1
	cmpunordpd	xmm4, xmm2
	movapd	xmm6, xmm5
	andpd	xmm6, xmm8
	orpd	xmm6, xmm9
	movapd	xmm7, xmm1
	andpd	xmm7, xmm8
	orpd	xmm7, xmm9
	movapd	xmm3, xmm5
	cmpneqpd	xmm3, xmm2
	andpd	xmm3, xmm6
	movapd	xmm6, xmm1
	cmpneqpd	xmm6, xmm2
	andpd	xmm6, xmm7
	blendvpd	xmm3, xmm5, xmm0
	movapd	xmm0, xmm4
	blendvpd	xmm6, xmm1, xmm0
	cvttpd2dq	xmm0, xmm3
	cvttpd2dq	xmm1, xmm6
	pshufb	xmm0, xmm10
	pextrw	word ptr [r8 + rsi], xmm0, 0
	pshufb	xmm1, xmm10
	pextrw	word ptr [r8 + rsi + 2], xmm1, 0
	add	rsi, 4
	cmp	rdx, rsi
	jne	.LBB4_703
# %bb.704:
	cmp	rdx, rax
	je	.LBB4_498
	jmp	.LBB4_705
.LBB4_712:
	mov	edx, eax
	and	edx, -8
	xor	esi, esi
	xorps	xmm2, xmm2
	movdqa	xmm8, xmmword ptr [rip + .LCPI4_6] # xmm8 = [1,1,1,1]
.LBB4_713:                              # =>This Inner Loop Header: Depth=1
	movups	xmm3, xmmword ptr [rcx + 4*rsi]
	movups	xmm4, xmmword ptr [rcx + 4*rsi + 16]
	movaps	xmm0, xmm3
	cmpordps	xmm0, xmm2
	movaps	xmm1, xmm4
	cmpordps	xmm1, xmm2
	movaps	xmm6, xmm3
	psrad	xmm6, 31
	por	xmm6, xmm8
	movaps	xmm7, xmm4
	psrad	xmm7, 31
	por	xmm7, xmm8
	cvtdq2ps	xmm6, xmm6
	cvtdq2ps	xmm7, xmm7
	movaps	xmm5, xmm3
	cmpneqps	xmm5, xmm2
	andps	xmm5, xmm6
	movaps	xmm6, xmm4
	cmpneqps	xmm6, xmm2
	andps	xmm6, xmm7
	blendvps	xmm3, xmm5, xmm0
	movaps	xmm0, xmm1
	blendvps	xmm4, xmm6, xmm0
	cvttps2dq	xmm0, xmm3
	packusdw	xmm0, xmm0
	packuswb	xmm0, xmm0
	cvttps2dq	xmm1, xmm4
	packusdw	xmm1, xmm1
	packuswb	xmm1, xmm1
	movd	dword ptr [r8 + rsi], xmm0
	movd	dword ptr [r8 + rsi + 4], xmm1
	add	rsi, 8
	cmp	rdx, rsi
	jne	.LBB4_713
# %bb.714:
	cmp	rdx, rax
	je	.LBB4_498
	jmp	.LBB4_715
.LBB4_1035:
	movd	xmm0, dword ptr [rip + .LCPI4_10] # xmm0 = mem[0],zero,zero,zero
.LBB4_1036:
	jle	.LBB4_1038
# %bb.1037:
	movd	xmm0, dword ptr [rip + .LCPI4_11] # xmm0 = mem[0],zero,zero,zero
.LBB4_1038:
	movd	dword ptr [r8 + 4*rdx], xmm0
	or	rdx, 1
.LBB4_1039:
	add	rsi, rax
	je	.LBB4_498
# %bb.1040:
	movd	xmm0, dword ptr [rip + .LCPI4_10] # xmm0 = mem[0],zero,zero,zero
	movd	xmm1, dword ptr [rip + .LCPI4_11] # xmm1 = mem[0],zero,zero,zero
	jmp	.LBB4_1042
.LBB4_1041:                             #   in Loop: Header=BB4_1042 Depth=1
	movd	dword ptr [r8 + 4*rdx + 4], xmm3
	add	rdx, 2
	cmp	rax, rdx
	je	.LBB4_498
.LBB4_1042:                             # =>This Inner Loop Header: Depth=1
	cmp	byte ptr [rcx + rdx], 0
	movdqa	xmm2, xmm0
	jne	.LBB4_1043
# %bb.1046:                             #   in Loop: Header=BB4_1042 Depth=1
	pxor	xmm2, xmm2
	movdqa	xmm3, xmm1
	jle	.LBB4_1047
.LBB4_1044:                             #   in Loop: Header=BB4_1042 Depth=1
	movd	dword ptr [r8 + 4*rdx], xmm3
	cmp	byte ptr [rcx + rdx + 1], 0
	movdqa	xmm2, xmm0
	jne	.LBB4_1045
.LBB4_1048:                             #   in Loop: Header=BB4_1042 Depth=1
	pxor	xmm2, xmm2
	movdqa	xmm3, xmm1
	jg	.LBB4_1041
	jmp	.LBB4_1049
.LBB4_1043:                             #   in Loop: Header=BB4_1042 Depth=1
	movdqa	xmm3, xmm1
	jg	.LBB4_1044
.LBB4_1047:                             #   in Loop: Header=BB4_1042 Depth=1
	movdqa	xmm3, xmm2
	movd	dword ptr [r8 + 4*rdx], xmm3
	cmp	byte ptr [rcx + rdx + 1], 0
	movdqa	xmm2, xmm0
	je	.LBB4_1048
.LBB4_1045:                             #   in Loop: Header=BB4_1042 Depth=1
	movdqa	xmm3, xmm1
	jg	.LBB4_1041
.LBB4_1049:                             #   in Loop: Header=BB4_1042 Depth=1
	movdqa	xmm3, xmm2
	jmp	.LBB4_1041
.LBB4_808:
	xor	edi, edi
.LBB4_809:
	test	r9b, 1
	je	.LBB4_811
# %bb.810:
	movupd	xmm2, xmmword ptr [rcx + 8*rdi]
	xorpd	xmm1, xmm1
	movapd	xmm0, xmm2
	cmpunordpd	xmm0, xmm1
	movapd	xmm3, xmmword ptr [rip + .LCPI4_0] # xmm3 = [-0.0E+0,-0.0E+0]
	andpd	xmm3, xmm2
	orpd	xmm3, xmmword ptr [rip + .LCPI4_1]
	cmpneqpd	xmm1, xmm2
	andpd	xmm1, xmm3
	blendvpd	xmm1, xmm2, xmm0
	movsd	xmm0, qword ptr [rip + .LCPI4_3] # xmm0 = mem[0],zero
	movapd	xmm2, xmm1
	subsd	xmm2, xmm0
	cvttsd2si	rax, xmm2
	xor	rax, r11
	cvttsd2si	rdx, xmm1
	ucomisd	xmm1, xmm0
	cmovae	rdx, rax
	unpckhpd	xmm1, xmm1                      # xmm1 = xmm1[1,1]
	movapd	xmm2, xmm1
	subsd	xmm2, xmm0
	cvttsd2si	rax, xmm2
	xor	rax, r11
	cvttsd2si	rbx, xmm1
	ucomisd	xmm1, xmm0
	cmovae	rbx, rax
	movq	xmm0, rdx
	movq	xmm1, rbx
	punpcklqdq	xmm0, xmm1              # xmm0 = xmm0[0],xmm1[0]
	movdqu	xmmword ptr [r8 + 8*rdi], xmm0
.LBB4_811:
	cmp	rsi, r10
	je	.LBB4_498
.LBB4_812:
	movapd	xmm0, xmmword ptr [rip + .LCPI4_0] # xmm0 = [-0.0E+0,-0.0E+0]
	movsd	xmm1, qword ptr [rip + .LCPI4_2] # xmm1 = mem[0],zero
	xorpd	xmm2, xmm2
	movsd	xmm3, qword ptr [rip + .LCPI4_3] # xmm3 = mem[0],zero
.LBB4_813:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm4, qword ptr [rcx + 8*rsi]   # xmm4 = mem[0],zero
	movapd	xmm5, xmm4
	andpd	xmm5, xmm0
	orpd	xmm5, xmm1
	movapd	xmm6, xmm4
	cmpeqsd	xmm6, xmm2
	andnpd	xmm6, xmm5
	movapd	xmm5, xmm4
	cmpunordsd	xmm5, xmm4
	andpd	xmm4, xmm5
	andnpd	xmm5, xmm6
	orpd	xmm5, xmm4
	movapd	xmm4, xmm5
	subsd	xmm4, xmm3
	cvttsd2si	rax, xmm4
	xor	rax, r11
	cvttsd2si	rdx, xmm5
	ucomisd	xmm5, xmm3
	cmovae	rdx, rax
	mov	qword ptr [r8 + 8*rsi], rdx
	add	rsi, 1
	cmp	r10, rsi
	jne	.LBB4_813
	jmp	.LBB4_498
.LBB4_814:
	xor	esi, esi
.LBB4_815:
	test	r9b, 1
	je	.LBB4_817
# %bb.816:
	movq	xmm2, qword ptr [rcx + rsi]     # xmm2 = mem[0],zero
	movq	xmm3, qword ptr [rcx + rsi + 8] # xmm3 = mem[0],zero
	pxor	xmm4, xmm4
	movdqa	xmm0, xmm2
	pcmpgtb	xmm0, xmm4
	pmovsxbw	xmm0, xmm0
	movdqa	xmm1, xmm3
	pcmpgtb	xmm1, xmm4
	pmovsxbw	xmm1, xmm1
	pcmpeqb	xmm2, xmm4
	pcmpeqd	xmm5, xmm5
	pxor	xmm2, xmm5
	pmovsxbw	xmm2, xmm2
	pcmpeqb	xmm3, xmm4
	pxor	xmm3, xmm5
	pmovsxbw	xmm3, xmm3
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_19] # xmm4 = [1,1,1,1,1,1,1,1]
	pblendvb	xmm2, xmm4, xmm0
	movdqa	xmm0, xmm1
	pblendvb	xmm3, xmm4, xmm0
	movdqu	xmmword ptr [r8 + 2*rsi], xmm2
	movdqu	xmmword ptr [r8 + 2*rsi + 16], xmm3
.LBB4_817:
	cmp	rdx, r10
	je	.LBB4_498
	jmp	.LBB4_818
.LBB4_823:
	xor	esi, esi
.LBB4_824:
	test	r9b, 1
	je	.LBB4_826
# %bb.825:
	movq	xmm0, qword ptr [rcx + rsi]     # xmm0 = mem[0],zero
	movq	xmm1, qword ptr [rcx + rsi + 8] # xmm1 = mem[0],zero
	pxor	xmm2, xmm2
	pcmpeqb	xmm0, xmm2
	pcmpeqd	xmm3, xmm3
	pxor	xmm0, xmm3
	pmovzxbw	xmm0, xmm0                      # xmm0 = xmm0[0],zero,xmm0[1],zero,xmm0[2],zero,xmm0[3],zero,xmm0[4],zero,xmm0[5],zero,xmm0[6],zero,xmm0[7],zero
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_19] # xmm4 = [1,1,1,1,1,1,1,1]
	pand	xmm0, xmm4
	pcmpeqb	xmm1, xmm2
	pxor	xmm1, xmm3
	pmovzxbw	xmm1, xmm1                      # xmm1 = xmm1[0],zero,xmm1[1],zero,xmm1[2],zero,xmm1[3],zero,xmm1[4],zero,xmm1[5],zero,xmm1[6],zero,xmm1[7],zero
	pand	xmm1, xmm4
	movdqu	xmmword ptr [r8 + 2*rsi], xmm0
	movdqu	xmmword ptr [r8 + 2*rsi + 16], xmm1
.LBB4_826:
	cmp	rdx, r10
	je	.LBB4_498
	jmp	.LBB4_827
.LBB4_831:
	xor	esi, esi
.LBB4_832:
	test	r9b, 1
	je	.LBB4_834
# %bb.833:
	movzx	eax, word ptr [rcx + rsi]
	movd	xmm2, eax
	movzx	eax, word ptr [rcx + rsi + 2]
	movd	xmm3, eax
	xorpd	xmm4, xmm4
	movdqa	xmm0, xmm2
	pcmpgtb	xmm0, xmm4
	pmovsxbq	xmm0, xmm0
	movdqa	xmm1, xmm3
	pcmpgtb	xmm1, xmm4
	pmovsxbq	xmm1, xmm1
	pcmpeqb	xmm2, xmm4
	pcmpeqd	xmm5, xmm5
	pxor	xmm2, xmm5
	pmovsxbq	xmm2, xmm2
	pcmpeqb	xmm3, xmm4
	pxor	xmm3, xmm5
	pmovsxbq	xmm3, xmm3
	movapd	xmm4, xmmword ptr [rip + .LCPI4_13] # xmm4 = [1,1]
	blendvpd	xmm2, xmm4, xmm0
	movdqa	xmm0, xmm1
	blendvpd	xmm3, xmm4, xmm0
	movupd	xmmword ptr [r8 + 8*rsi], xmm2
	movupd	xmmword ptr [r8 + 8*rsi + 16], xmm3
.LBB4_834:
	cmp	rdx, r10
	je	.LBB4_498
	jmp	.LBB4_835
.LBB4_840:
	xor	esi, esi
.LBB4_841:
	test	r9b, 1
	je	.LBB4_843
# %bb.842:
	movdqu	xmm0, xmmword ptr [rcx + 8*rsi]
	movdqu	xmm1, xmmword ptr [rcx + 8*rsi + 16]
	pxor	xmm2, xmm2
	pcmpeqq	xmm0, xmm2
	movdqa	xmm3, xmmword ptr [rip + .LCPI4_13] # xmm3 = [1,1]
	pandn	xmm0, xmm3
	pcmpeqq	xmm1, xmm2
	pandn	xmm1, xmm3
	movdqu	xmmword ptr [r8 + 8*rsi], xmm0
	movdqu	xmmword ptr [r8 + 8*rsi + 16], xmm1
.LBB4_843:
	cmp	rdx, r10
	je	.LBB4_498
	jmp	.LBB4_844
.LBB4_848:
	xor	esi, esi
.LBB4_849:
	test	r9b, 1
	je	.LBB4_851
# %bb.850:
	movzx	eax, word ptr [rcx + rsi]
	movd	xmm0, eax
	movzx	eax, word ptr [rcx + rsi + 2]
	movd	xmm1, eax
	pxor	xmm2, xmm2
	pcmpeqb	xmm0, xmm2
	pcmpeqd	xmm3, xmm3
	pxor	xmm0, xmm3
	pmovzxbq	xmm0, xmm0                      # xmm0 = xmm0[0],zero,zero,zero,zero,zero,zero,zero,xmm0[1],zero,zero,zero,zero,zero,zero,zero
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_13] # xmm4 = [1,1]
	pand	xmm0, xmm4
	pcmpeqb	xmm1, xmm2
	pxor	xmm1, xmm3
	pmovzxbq	xmm1, xmm1                      # xmm1 = xmm1[0],zero,zero,zero,zero,zero,zero,zero,xmm1[1],zero,zero,zero,zero,zero,zero,zero
	pand	xmm1, xmm4
	movdqu	xmmword ptr [r8 + 8*rsi], xmm0
	movdqu	xmmword ptr [r8 + 8*rsi + 16], xmm1
.LBB4_851:
	cmp	rdx, r10
	je	.LBB4_498
	jmp	.LBB4_852
.LBB4_900:
	xor	esi, esi
.LBB4_901:
	test	r9b, 1
	je	.LBB4_903
# %bb.902:
	movdqu	xmm0, xmmword ptr [rcx + 4*rsi]
	movdqu	xmm1, xmmword ptr [rcx + 4*rsi + 16]
	pxor	xmm2, xmm2
	pcmpeqd	xmm0, xmm2
	movdqa	xmm3, xmmword ptr [rip + .LCPI4_6] # xmm3 = [1,1,1,1]
	pandn	xmm0, xmm3
	pcmpeqd	xmm1, xmm2
	pandn	xmm1, xmm3
	movdqu	xmmword ptr [r8 + 4*rsi], xmm0
	movdqu	xmmword ptr [r8 + 4*rsi + 16], xmm1
.LBB4_903:
	cmp	rdx, r10
	je	.LBB4_498
	jmp	.LBB4_904
.LBB4_908:
	xor	esi, esi
.LBB4_909:
	test	r9b, 1
	je	.LBB4_911
# %bb.910:
	movd	xmm2, dword ptr [rcx + rsi]     # xmm2 = mem[0],zero,zero,zero
	movd	xmm3, dword ptr [rcx + rsi + 4] # xmm3 = mem[0],zero,zero,zero
	xorps	xmm4, xmm4
	movdqa	xmm0, xmm2
	pcmpgtb	xmm0, xmm4
	pmovsxbd	xmm0, xmm0
	movdqa	xmm1, xmm3
	pcmpgtb	xmm1, xmm4
	pmovsxbd	xmm1, xmm1
	pcmpeqb	xmm2, xmm4
	pcmpeqd	xmm5, xmm5
	pxor	xmm2, xmm5
	pmovsxbd	xmm2, xmm2
	pcmpeqb	xmm3, xmm4
	pxor	xmm3, xmm5
	pmovsxbd	xmm3, xmm3
	movaps	xmm4, xmmword ptr [rip + .LCPI4_6] # xmm4 = [1,1,1,1]
	blendvps	xmm2, xmm4, xmm0
	movdqa	xmm0, xmm1
	blendvps	xmm3, xmm4, xmm0
	movups	xmmword ptr [r8 + 4*rsi], xmm2
	movups	xmmword ptr [r8 + 4*rsi + 16], xmm3
.LBB4_911:
	cmp	rdx, r10
	je	.LBB4_498
	jmp	.LBB4_912
.LBB4_856:
	xor	esi, esi
.LBB4_857:
	test	r9b, 1
	je	.LBB4_859
# %bb.858:
	movdqu	xmm1, xmmword ptr [rcx + 4*rsi]
	pxor	xmm2, xmm2
	movdqa	xmm0, xmm1
	movdqa	xmm3, xmm1
	psrad	xmm3, 31
	por	xmm3, xmmword ptr [rip + .LCPI4_6]
	cmpordps	xmm0, xmm2
	cvtdq2ps	xmm3, xmm3
	cmpneqps	xmm2, xmm1
	andps	xmm2, xmm3
	blendvps	xmm1, xmm2, xmm0
	movaps	xmm2, xmmword ptr [rip + .LCPI4_8] # xmm2 = [2.14748365E+9,2.14748365E+9,2.14748365E+9,2.14748365E+9]
	movaps	xmm0, xmm1
	cvttps2dq	xmm3, xmm1
	subps	xmm1, xmm2
	cvttps2dq	xmm1, xmm1
	xorps	xmm1, xmmword ptr [rip + .LCPI4_9]
	cmpltps	xmm0, xmm2
	blendvps	xmm1, xmm3, xmm0
	movups	xmmword ptr [r8 + 4*rsi], xmm1
.LBB4_859:
	cmp	rdx, rax
	je	.LBB4_498
.LBB4_860:
	xorps	xmm0, xmm0
.LBB4_861:                              # =>This Inner Loop Header: Depth=1
	movss	xmm1, dword ptr [rcx + 4*rdx]   # xmm1 = mem[0],zero,zero,zero
	ucomiss	xmm1, xmm1
	jp	.LBB4_863
# %bb.862:                              #   in Loop: Header=BB4_861 Depth=1
	movmskps	esi, xmm1
	and	esi, 1
	neg	esi
	or	esi, 1
	xorps	xmm2, xmm2
	cvtsi2ss	xmm2, esi
	cmpeqss	xmm1, xmm0
	andnps	xmm1, xmm2
.LBB4_863:                              #   in Loop: Header=BB4_861 Depth=1
	cvttss2si	rsi, xmm1
	mov	dword ptr [r8 + 4*rdx], esi
	add	rdx, 1
	cmp	rax, rdx
	jne	.LBB4_861
	jmp	.LBB4_498
.LBB4_917:
	xor	esi, esi
.LBB4_918:
	test	r9b, 1
	je	.LBB4_920
# %bb.919:
	movd	xmm0, dword ptr [rcx + rsi]     # xmm0 = mem[0],zero,zero,zero
	movd	xmm1, dword ptr [rcx + rsi + 4] # xmm1 = mem[0],zero,zero,zero
	pxor	xmm2, xmm2
	pcmpeqb	xmm0, xmm2
	pcmpeqd	xmm3, xmm3
	pxor	xmm0, xmm3
	pmovzxbd	xmm0, xmm0                      # xmm0 = xmm0[0],zero,zero,zero,xmm0[1],zero,zero,zero,xmm0[2],zero,zero,zero,xmm0[3],zero,zero,zero
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_6] # xmm4 = [1,1,1,1]
	pand	xmm0, xmm4
	pcmpeqb	xmm1, xmm2
	pxor	xmm1, xmm3
	pmovzxbd	xmm1, xmm1                      # xmm1 = xmm1[0],zero,zero,zero,xmm1[1],zero,zero,zero,xmm1[2],zero,zero,zero,xmm1[3],zero,zero,zero
	pand	xmm1, xmm4
	movdqu	xmmword ptr [r8 + 4*rsi], xmm0
	movdqu	xmmword ptr [r8 + 4*rsi + 16], xmm1
.LBB4_920:
	cmp	rdx, r10
	je	.LBB4_498
	jmp	.LBB4_921
.LBB4_925:
	xor	esi, esi
.LBB4_926:
	test	r9b, 1
	je	.LBB4_928
# %bb.927:
	movdqu	xmm1, xmmword ptr [rcx + 4*rsi]
	movdqu	xmm2, xmmword ptr [rcx + 4*rsi + 16]
	pxor	xmm3, xmm3
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_6] # xmm4 = [1,1,1,1]
	movdqa	xmm0, xmm4
	pcmpgtd	xmm0, xmm1
	movdqa	xmm5, xmm1
	pcmpeqd	xmm5, xmm3
	pcmpeqd	xmm1, xmm1
	pxor	xmm5, xmm1
	pcmpeqd	xmm3, xmm2
	pxor	xmm3, xmm1
	movdqa	xmm1, xmm4
	pcmpgtd	xmm1, xmm2
	movdqa	xmm2, xmm4
	blendvps	xmm2, xmm5, xmm0
	movdqa	xmm0, xmm1
	blendvps	xmm4, xmm3, xmm0
	movups	xmmword ptr [r8 + 4*rsi], xmm2
	movups	xmmword ptr [r8 + 4*rsi + 16], xmm4
.LBB4_928:
	cmp	rdx, r11
	je	.LBB4_498
	jmp	.LBB4_929
.LBB4_934:
	xor	esi, esi
.LBB4_935:
	test	r9b, 1
	je	.LBB4_937
# %bb.936:
	movdqu	xmm0, xmmword ptr [rcx + 4*rsi]
	movdqu	xmm1, xmmword ptr [rcx + 4*rsi + 16]
	pxor	xmm2, xmm2
	pcmpeqd	xmm0, xmm2
	pcmpeqd	xmm3, xmm3
	pxor	xmm0, xmm3
	packssdw	xmm0, xmm0
	packsswb	xmm0, xmm0
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_18] # xmm4 = <1,1,1,1,u,u,u,u,u,u,u,u,u,u,u,u>
	pand	xmm0, xmm4
	pcmpeqd	xmm1, xmm2
	pxor	xmm1, xmm3
	packssdw	xmm1, xmm1
	packsswb	xmm1, xmm1
	pand	xmm1, xmm4
	movd	dword ptr [r8 + rsi], xmm0
	movd	dword ptr [r8 + rsi + 4], xmm1
.LBB4_937:
	cmp	rdx, rax
	je	.LBB4_498
	jmp	.LBB4_938
.LBB4_942:
	xor	eax, eax
.LBB4_943:
	test	r9b, 1
	je	.LBB4_945
# %bb.944:
	movdqu	xmm1, xmmword ptr [rcx + rax]
	movdqu	xmm2, xmmword ptr [rcx + rax + 16]
	pxor	xmm3, xmm3
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_21] # xmm4 = [1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]
	movdqa	xmm0, xmm4
	pcmpgtb	xmm0, xmm1
	movdqa	xmm5, xmm1
	pcmpeqb	xmm5, xmm3
	pcmpeqd	xmm1, xmm1
	pxor	xmm5, xmm1
	pcmpeqb	xmm3, xmm2
	pxor	xmm3, xmm1
	movdqa	xmm1, xmm4
	pcmpgtb	xmm1, xmm2
	movdqa	xmm2, xmm4
	pblendvb	xmm2, xmm5, xmm0
	movdqa	xmm0, xmm1
	pblendvb	xmm4, xmm3, xmm0
	movdqu	xmmword ptr [r8 + rax], xmm2
	movdqu	xmmword ptr [r8 + rax + 16], xmm4
.LBB4_945:
	cmp	rsi, r10
	je	.LBB4_498
	jmp	.LBB4_946
.LBB4_951:
	xor	esi, esi
.LBB4_952:
	test	r9b, 1
	je	.LBB4_954
# %bb.953:
	movdqu	xmm0, xmmword ptr [rcx + 8*rsi]
	movdqu	xmm1, xmmword ptr [rcx + 8*rsi + 16]
	pxor	xmm2, xmm2
	pcmpeqq	xmm0, xmm2
	pcmpeqd	xmm3, xmm3
	pxor	xmm0, xmm3
	packssdw	xmm0, xmm0
	packssdw	xmm0, xmm0
	packsswb	xmm0, xmm0
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_15] # xmm4 = <1,1,u,u,u,u,u,u,u,u,u,u,u,u,u,u>
	pand	xmm0, xmm4
	pcmpeqq	xmm1, xmm2
	pxor	xmm1, xmm3
	packssdw	xmm1, xmm1
	packssdw	xmm1, xmm1
	packsswb	xmm1, xmm1
	pextrw	word ptr [r8 + rsi], xmm0, 0
	pand	xmm1, xmm4
	pextrw	word ptr [r8 + rsi + 2], xmm1, 0
.LBB4_954:
	cmp	rdx, rax
	je	.LBB4_498
	jmp	.LBB4_955
.LBB4_959:
	xor	esi, esi
.LBB4_960:
	test	r9b, 1
	je	.LBB4_962
# %bb.961:
	movdqu	xmm0, xmmword ptr [rcx + 2*rsi]
	movdqu	xmm1, xmmword ptr [rcx + 2*rsi + 16]
	pxor	xmm2, xmm2
	pcmpeqw	xmm0, xmm2
	pcmpeqd	xmm3, xmm3
	pxor	xmm0, xmm3
	packsswb	xmm0, xmm0
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_20] # xmm4 = <1,1,1,1,1,1,1,1,u,u,u,u,u,u,u,u>
	pand	xmm0, xmm4
	pcmpeqw	xmm1, xmm2
	pxor	xmm1, xmm3
	packsswb	xmm1, xmm1
	pand	xmm1, xmm4
	punpcklqdq	xmm0, xmm1              # xmm0 = xmm0[0],xmm1[0]
	movdqu	xmmword ptr [r8 + rsi], xmm0
.LBB4_962:
	cmp	rdx, rax
	je	.LBB4_498
	jmp	.LBB4_963
.LBB4_967:
	xor	esi, esi
.LBB4_968:
	test	r9b, 1
	je	.LBB4_970
# %bb.969:
	movdqu	xmm0, xmmword ptr [rcx + 2*rsi]
	movdqu	xmm1, xmmword ptr [rcx + 2*rsi + 16]
	pxor	xmm2, xmm2
	pcmpeqw	xmm0, xmm2
	movdqa	xmm3, xmmword ptr [rip + .LCPI4_19] # xmm3 = [1,1,1,1,1,1,1,1]
	pandn	xmm0, xmm3
	pcmpeqw	xmm1, xmm2
	pandn	xmm1, xmm3
	movdqu	xmmword ptr [r8 + 2*rsi], xmm0
	movdqu	xmmword ptr [r8 + 2*rsi + 16], xmm1
.LBB4_970:
	cmp	rdx, r10
	je	.LBB4_498
	jmp	.LBB4_971
.LBB4_975:
	xor	eax, eax
.LBB4_976:
	test	r9b, 1
	je	.LBB4_978
# %bb.977:
	movdqu	xmm2, xmmword ptr [rcx + 2*rax]
	movdqu	xmm3, xmmword ptr [rcx + 2*rax + 16]
	pxor	xmm4, xmm4
	movdqa	xmm0, xmm2
	pcmpgtw	xmm0, xmm4
	packsswb	xmm0, xmm0
	movdqa	xmm1, xmm3
	pcmpgtw	xmm1, xmm4
	packsswb	xmm1, xmm1
	pcmpeqw	xmm2, xmm4
	pcmpeqd	xmm5, xmm5
	pxor	xmm2, xmm5
	packsswb	xmm2, xmm2
	pcmpeqw	xmm3, xmm4
	pxor	xmm3, xmm5
	packsswb	xmm3, xmm3
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_20] # xmm4 = <1,1,1,1,1,1,1,1,u,u,u,u,u,u,u,u>
	pblendvb	xmm2, xmm4, xmm0
	movdqa	xmm0, xmm1
	pblendvb	xmm3, xmm4, xmm0
	punpcklqdq	xmm2, xmm3              # xmm2 = xmm2[0],xmm3[0]
	movdqu	xmmword ptr [r8 + rax], xmm2
.LBB4_978:
	cmp	rsi, r10
	je	.LBB4_498
	jmp	.LBB4_979
.LBB4_984:
	xor	esi, esi
.LBB4_985:
	test	r9b, 1
	je	.LBB4_987
# %bb.986:
	movdqu	xmm1, xmmword ptr [rcx + 2*rsi]
	movdqu	xmm2, xmmword ptr [rcx + 2*rsi + 16]
	pxor	xmm3, xmm3
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_19] # xmm4 = [1,1,1,1,1,1,1,1]
	movdqa	xmm0, xmm4
	pcmpgtw	xmm0, xmm1
	movdqa	xmm5, xmm1
	pcmpeqw	xmm5, xmm3
	pcmpeqd	xmm1, xmm1
	pxor	xmm5, xmm1
	pcmpeqw	xmm3, xmm2
	pxor	xmm3, xmm1
	movdqa	xmm1, xmm4
	pcmpgtw	xmm1, xmm2
	movdqa	xmm2, xmm4
	pblendvb	xmm2, xmm5, xmm0
	movdqa	xmm0, xmm1
	pblendvb	xmm4, xmm3, xmm0
	movdqu	xmmword ptr [r8 + 2*rsi], xmm2
	movdqu	xmmword ptr [r8 + 2*rsi + 16], xmm4
.LBB4_987:
	cmp	rdx, r11
	je	.LBB4_498
	jmp	.LBB4_988
.LBB4_993:
	xor	eax, eax
.LBB4_994:
	test	r9b, 1
	je	.LBB4_996
# %bb.995:
	movdqu	xmm2, xmmword ptr [rcx + 8*rax]
	movdqu	xmm3, xmmword ptr [rcx + 8*rax + 16]
	pxor	xmm4, xmm4
	movdqa	xmm0, xmm2
	pcmpgtq	xmm0, xmm4
	packssdw	xmm0, xmm0
	packssdw	xmm0, xmm0
	packsswb	xmm0, xmm0
	movdqa	xmm1, xmm3
	pcmpgtq	xmm1, xmm4
	packssdw	xmm1, xmm1
	packssdw	xmm1, xmm1
	packsswb	xmm1, xmm1
	pcmpeqq	xmm2, xmm4
	pcmpeqd	xmm5, xmm5
	pxor	xmm2, xmm5
	packssdw	xmm2, xmm2
	packssdw	xmm2, xmm2
	packsswb	xmm2, xmm2
	pcmpeqq	xmm3, xmm4
	pxor	xmm3, xmm5
	packssdw	xmm3, xmm3
	packssdw	xmm3, xmm3
	packsswb	xmm3, xmm3
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_15] # xmm4 = <1,1,u,u,u,u,u,u,u,u,u,u,u,u,u,u>
	pblendvb	xmm2, xmm4, xmm0
	movdqa	xmm0, xmm1
	pblendvb	xmm3, xmm4, xmm0
	pextrw	word ptr [r8 + rax], xmm2, 0
	pextrw	word ptr [r8 + rax + 2], xmm3, 0
.LBB4_996:
	cmp	rsi, r10
	je	.LBB4_498
	jmp	.LBB4_997
.LBB4_1002:
	xor	esi, esi
.LBB4_1003:
	test	r9b, 1
	je	.LBB4_1005
# %bb.1004:
	movdqu	xmm0, xmmword ptr [rcx + rsi]
	movdqu	xmm1, xmmword ptr [rcx + rsi + 16]
	pxor	xmm2, xmm2
	pcmpeqb	xmm0, xmm2
	movdqa	xmm3, xmmword ptr [rip + .LCPI4_21] # xmm3 = [1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]
	pandn	xmm0, xmm3
	pcmpeqb	xmm1, xmm2
	pandn	xmm1, xmm3
	movdqu	xmmword ptr [r8 + rsi], xmm0
	movdqu	xmmword ptr [r8 + rsi + 16], xmm1
.LBB4_1005:
	cmp	rdx, rax
	je	.LBB4_498
	jmp	.LBB4_1006
.LBB4_1010:
	xor	eax, eax
.LBB4_1011:
	test	r9b, 1
	je	.LBB4_1013
# %bb.1012:
	movdqu	xmm2, xmmword ptr [rcx + 4*rax]
	movdqu	xmm3, xmmword ptr [rcx + 4*rax + 16]
	pxor	xmm4, xmm4
	movdqa	xmm0, xmm2
	pcmpgtd	xmm0, xmm4
	packssdw	xmm0, xmm0
	packsswb	xmm0, xmm0
	movdqa	xmm1, xmm3
	pcmpgtd	xmm1, xmm4
	packssdw	xmm1, xmm1
	packsswb	xmm1, xmm1
	pcmpeqd	xmm2, xmm4
	pcmpeqd	xmm5, xmm5
	pxor	xmm2, xmm5
	packssdw	xmm2, xmm2
	packsswb	xmm2, xmm2
	pcmpeqd	xmm3, xmm4
	pxor	xmm3, xmm5
	packssdw	xmm3, xmm3
	packsswb	xmm3, xmm3
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_18] # xmm4 = <1,1,1,1,u,u,u,u,u,u,u,u,u,u,u,u>
	pblendvb	xmm2, xmm4, xmm0
	movdqa	xmm0, xmm1
	pblendvb	xmm3, xmm4, xmm0
	movd	dword ptr [r8 + rax], xmm2
	movd	dword ptr [r8 + rax + 4], xmm3
.LBB4_1013:
	cmp	rsi, r10
	je	.LBB4_498
	jmp	.LBB4_1014
.LBB4_1019:
	xor	esi, esi
.LBB4_1020:
	test	r9b, 1
	je	.LBB4_1022
# %bb.1021:
	movdqu	xmm1, xmmword ptr [rcx + 8*rsi]
	movdqu	xmm2, xmmword ptr [rcx + 8*rsi + 16]
	pxor	xmm3, xmm3
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_13] # xmm4 = [1,1]
	movdqa	xmm0, xmm4
	pcmpgtq	xmm0, xmm1
	movdqa	xmm5, xmm1
	pcmpeqq	xmm5, xmm3
	pcmpeqd	xmm1, xmm1
	pxor	xmm5, xmm1
	pcmpeqq	xmm3, xmm2
	pxor	xmm3, xmm1
	movdqa	xmm1, xmm4
	pcmpgtq	xmm1, xmm2
	movdqa	xmm2, xmm4
	blendvpd	xmm2, xmm5, xmm0
	movdqa	xmm0, xmm1
	blendvpd	xmm4, xmm3, xmm0
	movupd	xmmword ptr [r8 + 8*rsi], xmm2
	movupd	xmmword ptr [r8 + 8*rsi + 16], xmm4
.LBB4_1022:
	cmp	rdx, r11
	je	.LBB4_498
	jmp	.LBB4_1023
.LBB4_864:
	xor	esi, esi
.LBB4_865:
	test	r9b, 1
	je	.LBB4_867
# %bb.866:
	movdqu	xmm0, xmmword ptr [rcx + 4*rsi]
	movdqu	xmm1, xmmword ptr [rcx + 4*rsi + 16]
	pxor	xmm2, xmm2
	pcmpeqd	xmm0, xmm2
	movdqa	xmm3, xmmword ptr [rip + .LCPI4_16] # xmm3 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0]
	pandn	xmm0, xmm3
	pcmpeqd	xmm1, xmm2
	pandn	xmm1, xmm3
	movdqu	xmmword ptr [r8 + 4*rsi], xmm0
	movdqu	xmmword ptr [r8 + 4*rsi + 16], xmm1
.LBB4_867:
	cmp	rdx, rax
	je	.LBB4_498
.LBB4_868:
	movd	xmm0, dword ptr [rip + .LCPI4_11] # xmm0 = mem[0],zero,zero,zero
	jmp	.LBB4_870
.LBB4_869:                              #   in Loop: Header=BB4_870 Depth=1
	movd	dword ptr [r8 + 4*rdx], xmm1
	add	rdx, 1
	cmp	rax, rdx
	je	.LBB4_498
.LBB4_870:                              # =>This Inner Loop Header: Depth=1
	cmp	dword ptr [rcx + 4*rdx], 0
	movdqa	xmm1, xmm0
	jne	.LBB4_869
# %bb.871:                              #   in Loop: Header=BB4_870 Depth=1
	pxor	xmm1, xmm1
	jmp	.LBB4_869
.LBB4_872:
	xor	esi, esi
.LBB4_873:
	test	r9b, 1
	je	.LBB4_875
# %bb.874:
	movq	xmm0, qword ptr [rcx + 2*rsi]   # xmm0 = mem[0],zero
	movq	xmm1, qword ptr [rcx + 2*rsi + 8] # xmm1 = mem[0],zero
	pxor	xmm2, xmm2
	pcmpeqw	xmm0, xmm2
	pcmpeqd	xmm3, xmm3
	pxor	xmm0, xmm3
	pmovzxwd	xmm0, xmm0                      # xmm0 = xmm0[0],zero,xmm0[1],zero,xmm0[2],zero,xmm0[3],zero
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_6] # xmm4 = [1,1,1,1]
	pand	xmm0, xmm4
	cvtdq2ps	xmm0, xmm0
	pcmpeqw	xmm1, xmm2
	pxor	xmm1, xmm3
	pmovzxwd	xmm1, xmm1                      # xmm1 = xmm1[0],zero,xmm1[1],zero,xmm1[2],zero,xmm1[3],zero
	pand	xmm1, xmm4
	cvtdq2ps	xmm1, xmm1
	movups	xmmword ptr [r8 + 4*rsi], xmm0
	movups	xmmword ptr [r8 + 4*rsi + 16], xmm1
.LBB4_875:
	cmp	rdx, rax
	je	.LBB4_498
.LBB4_876:
	movd	xmm0, dword ptr [rip + .LCPI4_11] # xmm0 = mem[0],zero,zero,zero
	jmp	.LBB4_878
.LBB4_877:                              #   in Loop: Header=BB4_878 Depth=1
	movd	dword ptr [r8 + 4*rdx], xmm1
	add	rdx, 1
	cmp	rax, rdx
	je	.LBB4_498
.LBB4_878:                              # =>This Inner Loop Header: Depth=1
	cmp	word ptr [rcx + 2*rdx], 0
	movdqa	xmm1, xmm0
	jne	.LBB4_877
# %bb.879:                              #   in Loop: Header=BB4_878 Depth=1
	pxor	xmm1, xmm1
	jmp	.LBB4_877
.LBB4_880:
	xor	esi, esi
.LBB4_881:
	test	r9b, 1
	je	.LBB4_883
# %bb.882:
	movq	xmm2, qword ptr [rcx + 2*rsi]   # xmm2 = mem[0],zero
	movq	xmm3, qword ptr [rcx + 2*rsi + 8] # xmm3 = mem[0],zero
	xorps	xmm4, xmm4
	movdqa	xmm0, xmm2
	pcmpgtw	xmm0, xmm4
	pmovsxwd	xmm0, xmm0
	movdqa	xmm1, xmm3
	pcmpgtw	xmm1, xmm4
	pmovsxwd	xmm1, xmm1
	pcmpeqw	xmm2, xmm4
	pcmpeqd	xmm5, xmm5
	pxor	xmm2, xmm5
	pmovsxwd	xmm2, xmm2
	cvtdq2ps	xmm2, xmm2
	pcmpeqw	xmm3, xmm4
	pxor	xmm3, xmm5
	pmovsxwd	xmm3, xmm3
	cvtdq2ps	xmm3, xmm3
	movaps	xmm4, xmmword ptr [rip + .LCPI4_16] # xmm4 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0]
	blendvps	xmm2, xmm4, xmm0
	movdqa	xmm0, xmm1
	blendvps	xmm3, xmm4, xmm0
	movups	xmmword ptr [r8 + 4*rsi], xmm2
	movups	xmmword ptr [r8 + 4*rsi + 16], xmm3
.LBB4_883:
	cmp	rdx, rax
	je	.LBB4_498
.LBB4_884:
	movd	xmm0, dword ptr [rip + .LCPI4_10] # xmm0 = mem[0],zero,zero,zero
	movd	xmm1, dword ptr [rip + .LCPI4_11] # xmm1 = mem[0],zero,zero,zero
	jmp	.LBB4_886
.LBB4_885:                              #   in Loop: Header=BB4_886 Depth=1
	movd	dword ptr [r8 + 4*rdx], xmm3
	add	rdx, 1
	cmp	rax, rdx
	je	.LBB4_498
.LBB4_886:                              # =>This Inner Loop Header: Depth=1
	cmp	word ptr [rcx + 2*rdx], 0
	movdqa	xmm2, xmm0
	jne	.LBB4_888
# %bb.887:                              #   in Loop: Header=BB4_886 Depth=1
	pxor	xmm2, xmm2
.LBB4_888:                              #   in Loop: Header=BB4_886 Depth=1
	movdqa	xmm3, xmm1
	jg	.LBB4_885
# %bb.889:                              #   in Loop: Header=BB4_886 Depth=1
	movdqa	xmm3, xmm2
	jmp	.LBB4_885
.LBB4_890:
	xor	esi, esi
.LBB4_891:
	test	r9b, 1
	je	.LBB4_893
# %bb.892:
	movdqu	xmm2, xmmword ptr [rcx + 4*rsi]
	movdqu	xmm3, xmmword ptr [rcx + 4*rsi + 16]
	xorps	xmm4, xmm4
	movdqa	xmm0, xmm2
	pcmpgtd	xmm0, xmm4
	movdqa	xmm1, xmm3
	pcmpgtd	xmm1, xmm4
	pcmpeqd	xmm2, xmm4
	pcmpeqd	xmm5, xmm5
	pxor	xmm2, xmm5
	cvtdq2ps	xmm2, xmm2
	pcmpeqd	xmm3, xmm4
	pxor	xmm3, xmm5
	cvtdq2ps	xmm3, xmm3
	movaps	xmm4, xmmword ptr [rip + .LCPI4_16] # xmm4 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0]
	blendvps	xmm2, xmm4, xmm0
	movdqa	xmm0, xmm1
	blendvps	xmm3, xmm4, xmm0
	movups	xmmword ptr [r8 + 4*rsi], xmm2
	movups	xmmword ptr [r8 + 4*rsi + 16], xmm3
.LBB4_893:
	cmp	rdx, rax
	je	.LBB4_498
.LBB4_894:
	movd	xmm0, dword ptr [rip + .LCPI4_10] # xmm0 = mem[0],zero,zero,zero
	movd	xmm1, dword ptr [rip + .LCPI4_11] # xmm1 = mem[0],zero,zero,zero
	jmp	.LBB4_896
.LBB4_895:                              #   in Loop: Header=BB4_896 Depth=1
	movd	dword ptr [r8 + 4*rdx], xmm3
	add	rdx, 1
	cmp	rax, rdx
	je	.LBB4_498
.LBB4_896:                              # =>This Inner Loop Header: Depth=1
	cmp	dword ptr [rcx + 4*rdx], 0
	movdqa	xmm2, xmm0
	jne	.LBB4_898
# %bb.897:                              #   in Loop: Header=BB4_896 Depth=1
	pxor	xmm2, xmm2
.LBB4_898:                              #   in Loop: Header=BB4_896 Depth=1
	movdqa	xmm3, xmm1
	jg	.LBB4_895
# %bb.899:                              #   in Loop: Header=BB4_896 Depth=1
	movdqa	xmm3, xmm2
	jmp	.LBB4_895
.LBB4_1028:
	xor	esi, esi
.LBB4_1029:
	test	r9b, 1
	je	.LBB4_1031
# %bb.1030:
	movd	xmm2, dword ptr [rcx + rsi]     # xmm2 = mem[0],zero,zero,zero
	movd	xmm3, dword ptr [rcx + rsi + 4] # xmm3 = mem[0],zero,zero,zero
	xorps	xmm4, xmm4
	movdqa	xmm0, xmm2
	pcmpgtb	xmm0, xmm4
	pmovsxbd	xmm0, xmm0
	movdqa	xmm1, xmm3
	pcmpgtb	xmm1, xmm4
	pmovsxbd	xmm1, xmm1
	pcmpeqb	xmm2, xmm4
	pcmpeqd	xmm5, xmm5
	pxor	xmm2, xmm5
	pmovsxbd	xmm2, xmm2
	cvtdq2ps	xmm2, xmm2
	pcmpeqb	xmm3, xmm4
	pxor	xmm3, xmm5
	pmovsxbd	xmm3, xmm3
	cvtdq2ps	xmm3, xmm3
	movaps	xmm4, xmmword ptr [rip + .LCPI4_16] # xmm4 = [1.0E+0,1.0E+0,1.0E+0,1.0E+0]
	blendvps	xmm2, xmm4, xmm0
	movdqa	xmm0, xmm1
	blendvps	xmm3, xmm4, xmm0
	movups	xmmword ptr [r8 + 4*rsi], xmm2
	movups	xmmword ptr [r8 + 4*rsi + 16], xmm3
.LBB4_1031:
	cmp	rdx, rax
	je	.LBB4_498
	jmp	.LBB4_1032
.LBB4_1050:
	xor	esi, esi
.LBB4_1051:
	test	r9b, 1
	je	.LBB4_1053
# %bb.1052:
	movd	xmm0, dword ptr [rcx + rsi]     # xmm0 = mem[0],zero,zero,zero
	movd	xmm1, dword ptr [rcx + rsi + 4] # xmm1 = mem[0],zero,zero,zero
	pxor	xmm2, xmm2
	pcmpeqb	xmm0, xmm2
	pcmpeqd	xmm3, xmm3
	pxor	xmm0, xmm3
	pmovzxbd	xmm0, xmm0                      # xmm0 = xmm0[0],zero,zero,zero,xmm0[1],zero,zero,zero,xmm0[2],zero,zero,zero,xmm0[3],zero,zero,zero
	movdqa	xmm4, xmmword ptr [rip + .LCPI4_6] # xmm4 = [1,1,1,1]
	pand	xmm0, xmm4
	cvtdq2ps	xmm0, xmm0
	pcmpeqb	xmm1, xmm2
	pxor	xmm1, xmm3
	pmovzxbd	xmm1, xmm1                      # xmm1 = xmm1[0],zero,zero,zero,xmm1[1],zero,zero,zero,xmm1[2],zero,zero,zero,xmm1[3],zero,zero,zero
	pand	xmm1, xmm4
	cvtdq2ps	xmm1, xmm1
	movups	xmmword ptr [r8 + 4*rsi], xmm0
	movups	xmmword ptr [r8 + 4*rsi + 16], xmm1
.LBB4_1053:
	cmp	rdx, rax
	jne	.LBB4_1054
.LBB4_498:
	lea	rsp, [rbp - 16]
	pop	rbx
	pop	r14
	pop	rbp
	ret
.Lfunc_end4:
	.size	arithmetic_unary_diff_type_sse4, .Lfunc_end4-arithmetic_unary_diff_type_sse4
                                        # -- End function
	.ident	"clang version 11.1.0"
	.section	".note.GNU-stack","",@progbits
	.addrsig
