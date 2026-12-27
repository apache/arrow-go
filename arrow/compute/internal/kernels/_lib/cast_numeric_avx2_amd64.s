	.text
	.intel_syntax noprefix
	.file	"cast_numeric.cc"
	.section	.rodata.cst8,"aM",@progbits,8
	.p2align	3                               # -- Begin function cast_type_numeric_avx2
.LCPI0_0:
	.quad	0x43e0000000000000              # double 9.2233720368547758E+18
.LCPI0_5:
	.quad	1                               # 0x1
.LCPI0_6:
	.quad	4841369599423283200             # 0x4330000000000000
.LCPI0_7:
	.quad	4985484787499139072             # 0x4530000000000000
.LCPI0_8:
	.quad	0x4530000000100000              # double 1.9342813118337666E+25
	.section	.rodata.cst4,"aM",@progbits,4
	.p2align	2
.LCPI0_1:
	.long	0x5f000000                      # float 9.22337203E+18
.LCPI0_2:
	.long	0x4f000000                      # float 2.14748365E+9
.LCPI0_3:
	.long	2147483648                      # 0x80000000
.LCPI0_13:
	.long	1258291200                      # 0x4b000000
.LCPI0_14:
	.long	1392508928                      # 0x53000000
.LCPI0_15:
	.long	0x53000080                      # float 5.49764202E+11
	.section	.rodata.cst16,"aM",@progbits,16
	.p2align	4
.LCPI0_4:
	.byte	0                               # 0x0
	.byte	8                               # 0x8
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
.LCPI0_9:
	.long	1127219200                      # 0x43300000
	.long	1160773632                      # 0x45300000
	.long	0                               # 0x0
	.long	0                               # 0x0
.LCPI0_10:
	.quad	0x4330000000000000              # double 4503599627370496
	.quad	0x4530000000000000              # double 1.9342813113834067E+25
.LCPI0_12:
	.byte	0                               # 0x0
	.byte	4                               # 0x4
	.byte	8                               # 0x8
	.byte	12                              # 0xc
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
	.section	.rodata.cst32,"aM",@progbits,32
	.p2align	5
.LCPI0_11:
	.byte	0                               # 0x0
	.byte	1                               # 0x1
	.byte	4                               # 0x4
	.byte	5                               # 0x5
	.byte	8                               # 0x8
	.byte	9                               # 0x9
	.byte	12                              # 0xc
	.byte	13                              # 0xd
	.byte	8                               # 0x8
	.byte	9                               # 0x9
	.byte	12                              # 0xc
	.byte	13                              # 0xd
	.byte	12                              # 0xc
	.byte	13                              # 0xd
	.byte	14                              # 0xe
	.byte	15                              # 0xf
	.byte	16                              # 0x10
	.byte	17                              # 0x11
	.byte	20                              # 0x14
	.byte	21                              # 0x15
	.byte	24                              # 0x18
	.byte	25                              # 0x19
	.byte	28                              # 0x1c
	.byte	29                              # 0x1d
	.byte	24                              # 0x18
	.byte	25                              # 0x19
	.byte	28                              # 0x1c
	.byte	29                              # 0x1d
	.byte	28                              # 0x1c
	.byte	29                              # 0x1d
	.byte	30                              # 0x1e
	.byte	31                              # 0x1f
.LCPI0_16:
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.short	255                             # 0xff
	.text
	.globl	cast_type_numeric_avx2
	.p2align	4, 0x90
	.type	cast_type_numeric_avx2,@function
cast_type_numeric_avx2:                 # @cast_type_numeric_avx2
# %bb.0:
	push	rbp
	mov	rbp, rsp
	push	r14
	push	rbx
	and	rsp, -8
                                        # kill: def $esi killed $esi def $rsi
	cmp	edi, 6
	jg	.LBB0_12
# %bb.1:
	cmp	edi, 3
	jle	.LBB0_24
# %bb.2:
	cmp	edi, 4
	je	.LBB0_42
# %bb.3:
	cmp	edi, 5
	je	.LBB0_49
# %bb.4:
	cmp	edi, 6
	jne	.LBB0_1031
# %bb.5:
	cmp	esi, 7
	jg	.LBB0_99
# %bb.6:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB0_167
# %bb.7:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB0_170
# %bb.8:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB0_1031
# %bb.9:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.10:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB0_11
# %bb.299:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB0_502
# %bb.300:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB0_502
.LBB0_11:
	xor	esi, esi
.LBB0_851:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_853
.LBB0_852:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_852
.LBB0_853:
	cmp	r8, 3
	jb	.LBB0_1031
.LBB0_854:                              # =>This Inner Loop Header: Depth=1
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
	jne	.LBB0_854
	jmp	.LBB0_1031
.LBB0_12:
	cmp	edi, 8
	jle	.LBB0_33
# %bb.13:
	cmp	edi, 9
	je	.LBB0_56
# %bb.14:
	cmp	edi, 11
	je	.LBB0_63
# %bb.15:
	cmp	edi, 12
	jne	.LBB0_1031
# %bb.16:
	cmp	esi, 6
	jg	.LBB0_85
# %bb.17:
	cmp	esi, 3
	jle	.LBB0_147
# %bb.18:
	cmp	esi, 4
	je	.LBB0_239
# %bb.19:
	cmp	esi, 5
	je	.LBB0_242
# %bb.20:
	cmp	esi, 6
	jne	.LBB0_1031
# %bb.21:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.22:
	mov	esi, r8d
	lea	rdi, [rsi - 1]
	mov	eax, esi
	and	eax, 3
	cmp	rdi, 3
	jae	.LBB0_395
# %bb.23:
	xor	edi, edi
	jmp	.LBB0_397
.LBB0_24:
	cmp	edi, 2
	je	.LBB0_71
# %bb.25:
	cmp	edi, 3
	jne	.LBB0_1031
# %bb.26:
	cmp	esi, 7
	jg	.LBB0_105
# %bb.27:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB0_173
# %bb.28:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB0_176
# %bb.29:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB0_1031
# %bb.30:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.31:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB0_32
# %bb.302:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB0_505
# %bb.303:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB0_505
.LBB0_32:
	xor	esi, esi
.LBB0_859:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_861
.LBB0_860:                              # =>This Inner Loop Header: Depth=1
	movsx	eax, byte ptr [rdx + rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_860
.LBB0_861:
	cmp	r8, 3
	jb	.LBB0_1031
.LBB0_862:                              # =>This Inner Loop Header: Depth=1
	movsx	eax, byte ptr [rdx + rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	movsx	eax, byte ptr [rdx + rsi + 1]
	mov	dword ptr [rcx + 4*rsi + 4], eax
	movsx	eax, byte ptr [rdx + rsi + 2]
	mov	dword ptr [rcx + 4*rsi + 8], eax
	movsx	eax, byte ptr [rdx + rsi + 3]
	mov	dword ptr [rcx + 4*rsi + 12], eax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_862
	jmp	.LBB0_1031
.LBB0_33:
	cmp	edi, 7
	je	.LBB0_78
# %bb.34:
	cmp	edi, 8
	jne	.LBB0_1031
# %bb.35:
	cmp	esi, 7
	jg	.LBB0_111
# %bb.36:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB0_179
# %bb.37:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB0_182
# %bb.38:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB0_1031
# %bb.39:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.40:
	mov	r9d, r8d
	cmp	r8d, 16
	jae	.LBB0_305
# %bb.41:
	xor	esi, esi
	jmp	.LBB0_579
.LBB0_42:
	cmp	esi, 7
	jg	.LBB0_117
# %bb.43:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB0_185
# %bb.44:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB0_188
# %bb.45:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB0_1031
# %bb.46:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.47:
	mov	r9d, r8d
	cmp	r8d, 32
	jae	.LBB0_308
# %bb.48:
	xor	esi, esi
	jmp	.LBB0_584
.LBB0_49:
	cmp	esi, 7
	jg	.LBB0_123
# %bb.50:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB0_191
# %bb.51:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB0_194
# %bb.52:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB0_1031
# %bb.53:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.54:
	mov	r9d, r8d
	cmp	r8d, 32
	jae	.LBB0_311
# %bb.55:
	xor	esi, esi
	jmp	.LBB0_589
.LBB0_56:
	cmp	esi, 7
	jg	.LBB0_129
# %bb.57:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB0_197
# %bb.58:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB0_200
# %bb.59:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB0_1031
# %bb.60:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.61:
	mov	r9d, r8d
	cmp	r8d, 16
	jae	.LBB0_314
# %bb.62:
	xor	esi, esi
	jmp	.LBB0_594
.LBB0_63:
	cmp	esi, 6
	jg	.LBB0_92
# %bb.64:
	cmp	esi, 3
	jle	.LBB0_152
# %bb.65:
	cmp	esi, 4
	je	.LBB0_245
# %bb.66:
	cmp	esi, 5
	je	.LBB0_248
# %bb.67:
	cmp	esi, 6
	jne	.LBB0_1031
# %bb.68:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.69:
	mov	r9d, r8d
	cmp	r8d, 16
	jae	.LBB0_400
# %bb.70:
	xor	esi, esi
	jmp	.LBB0_750
.LBB0_71:
	cmp	esi, 7
	jg	.LBB0_135
# %bb.72:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB0_203
# %bb.73:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB0_206
# %bb.74:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB0_1031
# %bb.75:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.76:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB0_77
# %bb.317:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB0_508
# %bb.318:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB0_508
.LBB0_77:
	xor	esi, esi
.LBB0_867:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_869
.LBB0_868:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_868
.LBB0_869:
	cmp	r8, 3
	jb	.LBB0_1031
.LBB0_870:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	movzx	eax, byte ptr [rdx + rsi + 1]
	mov	dword ptr [rcx + 4*rsi + 4], eax
	movzx	eax, byte ptr [rdx + rsi + 2]
	mov	dword ptr [rcx + 4*rsi + 8], eax
	movzx	eax, byte ptr [rdx + rsi + 3]
	mov	dword ptr [rcx + 4*rsi + 12], eax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_870
	jmp	.LBB0_1031
.LBB0_78:
	cmp	esi, 7
	jg	.LBB0_141
# %bb.79:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB0_209
# %bb.80:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB0_212
# %bb.81:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB0_1031
# %bb.82:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.83:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB0_84
# %bb.320:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB0_511
# %bb.321:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB0_511
.LBB0_84:
	xor	esi, esi
.LBB0_875:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_877
.LBB0_876:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_876
.LBB0_877:
	cmp	r8, 3
	jb	.LBB0_1031
.LBB0_878:                              # =>This Inner Loop Header: Depth=1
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
	jne	.LBB0_878
	jmp	.LBB0_1031
.LBB0_85:
	cmp	esi, 8
	jle	.LBB0_157
# %bb.86:
	cmp	esi, 9
	je	.LBB0_251
# %bb.87:
	cmp	esi, 11
	je	.LBB0_254
# %bb.88:
	cmp	esi, 12
	jne	.LBB0_1031
# %bb.89:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.90:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB0_91
# %bb.403:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB0_620
# %bb.404:
	lea	rax, [rcx + 8*r9]
	cmp	rax, rdx
	jbe	.LBB0_620
.LBB0_91:
	xor	esi, esi
.LBB0_955:
	mov	rax, rsi
	not	rax
	add	rax, r9
	mov	rdi, r9
	and	rdi, 7
	je	.LBB0_957
.LBB0_956:                              # =>This Inner Loop Header: Depth=1
	mov	rbx, qword ptr [rdx + 8*rsi]
	mov	qword ptr [rcx + 8*rsi], rbx
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_956
.LBB0_957:
	cmp	rax, 7
	jb	.LBB0_1031
.LBB0_958:                              # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rdx + 8*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	mov	rax, qword ptr [rdx + 8*rsi + 8]
	mov	qword ptr [rcx + 8*rsi + 8], rax
	mov	rax, qword ptr [rdx + 8*rsi + 16]
	mov	qword ptr [rcx + 8*rsi + 16], rax
	mov	rax, qword ptr [rdx + 8*rsi + 24]
	mov	qword ptr [rcx + 8*rsi + 24], rax
	mov	rax, qword ptr [rdx + 8*rsi + 32]
	mov	qword ptr [rcx + 8*rsi + 32], rax
	mov	rax, qword ptr [rdx + 8*rsi + 40]
	mov	qword ptr [rcx + 8*rsi + 40], rax
	mov	rax, qword ptr [rdx + 8*rsi + 48]
	mov	qword ptr [rcx + 8*rsi + 48], rax
	mov	rax, qword ptr [rdx + 8*rsi + 56]
	mov	qword ptr [rcx + 8*rsi + 56], rax
	add	rsi, 8
	cmp	r9, rsi
	jne	.LBB0_958
	jmp	.LBB0_1031
.LBB0_92:
	cmp	esi, 8
	jle	.LBB0_162
# %bb.93:
	cmp	esi, 9
	je	.LBB0_257
# %bb.94:
	cmp	esi, 11
	je	.LBB0_260
# %bb.95:
	cmp	esi, 12
	jne	.LBB0_1031
# %bb.96:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.97:
	mov	r9d, r8d
	cmp	r8d, 16
	jae	.LBB0_406
# %bb.98:
	xor	esi, esi
	jmp	.LBB0_755
.LBB0_99:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB0_215
# %bb.100:
	cmp	esi, 11
	je	.LBB0_263
# %bb.101:
	cmp	esi, 12
	jne	.LBB0_1031
# %bb.102:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.103:
	mov	r9d, r8d
	cmp	r8d, 16
	jae	.LBB0_409
# %bb.104:
	xor	esi, esi
	jmp	.LBB0_760
.LBB0_105:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB0_218
# %bb.106:
	cmp	esi, 11
	je	.LBB0_266
# %bb.107:
	cmp	esi, 12
	jne	.LBB0_1031
# %bb.108:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.109:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB0_110
# %bb.412:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB0_623
# %bb.413:
	lea	rax, [rcx + 8*r9]
	cmp	rax, rdx
	jbe	.LBB0_623
.LBB0_110:
	xor	esi, esi
.LBB0_963:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_965
.LBB0_964:                              # =>This Inner Loop Header: Depth=1
	movsx	eax, byte ptr [rdx + rsi]
	vcvtsi2sd	xmm0, xmm4, eax
	vmovsd	qword ptr [rcx + 8*rsi], xmm0
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_964
.LBB0_965:
	cmp	r8, 3
	jb	.LBB0_1031
.LBB0_966:                              # =>This Inner Loop Header: Depth=1
	movsx	eax, byte ptr [rdx + rsi]
	vcvtsi2sd	xmm0, xmm4, eax
	vmovsd	qword ptr [rcx + 8*rsi], xmm0
	movsx	eax, byte ptr [rdx + rsi + 1]
	vcvtsi2sd	xmm0, xmm4, eax
	vmovsd	qword ptr [rcx + 8*rsi + 8], xmm0
	movsx	eax, byte ptr [rdx + rsi + 2]
	vcvtsi2sd	xmm0, xmm4, eax
	vmovsd	qword ptr [rcx + 8*rsi + 16], xmm0
	movsx	eax, byte ptr [rdx + rsi + 3]
	vcvtsi2sd	xmm0, xmm4, eax
	vmovsd	qword ptr [rcx + 8*rsi + 24], xmm0
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_966
	jmp	.LBB0_1031
.LBB0_111:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB0_221
# %bb.112:
	cmp	esi, 11
	je	.LBB0_269
# %bb.113:
	cmp	esi, 12
	jne	.LBB0_1031
# %bb.114:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.115:
	mov	r9d, r8d
	cmp	r8d, 16
	jae	.LBB0_415
# %bb.116:
	xor	esi, esi
	jmp	.LBB0_765
.LBB0_117:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB0_224
# %bb.118:
	cmp	esi, 11
	je	.LBB0_272
# %bb.119:
	cmp	esi, 12
	jne	.LBB0_1031
# %bb.120:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.121:
	mov	r9d, r8d
	cmp	r8d, 16
	jae	.LBB0_418
# %bb.122:
	xor	esi, esi
	jmp	.LBB0_771
.LBB0_123:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB0_227
# %bb.124:
	cmp	esi, 11
	je	.LBB0_275
# %bb.125:
	cmp	esi, 12
	jne	.LBB0_1031
# %bb.126:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.127:
	mov	r9d, r8d
	cmp	r8d, 16
	jae	.LBB0_421
# %bb.128:
	xor	esi, esi
	jmp	.LBB0_776
.LBB0_129:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB0_230
# %bb.130:
	cmp	esi, 11
	je	.LBB0_278
# %bb.131:
	cmp	esi, 12
	jne	.LBB0_1031
# %bb.132:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.133:
	mov	r9d, r8d
	cmp	r8d, 16
	jae	.LBB0_424
# %bb.134:
	xor	esi, esi
	jmp	.LBB0_781
.LBB0_135:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB0_233
# %bb.136:
	cmp	esi, 11
	je	.LBB0_281
# %bb.137:
	cmp	esi, 12
	jne	.LBB0_1031
# %bb.138:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.139:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB0_140
# %bb.427:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB0_626
# %bb.428:
	lea	rax, [rcx + 8*r9]
	cmp	rax, rdx
	jbe	.LBB0_626
.LBB0_140:
	xor	esi, esi
.LBB0_971:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_973
.LBB0_972:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	vcvtsi2sd	xmm0, xmm4, eax
	vmovsd	qword ptr [rcx + 8*rsi], xmm0
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_972
.LBB0_973:
	cmp	r8, 3
	jb	.LBB0_1031
.LBB0_974:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	vcvtsi2sd	xmm0, xmm4, eax
	vmovsd	qword ptr [rcx + 8*rsi], xmm0
	movzx	eax, byte ptr [rdx + rsi + 1]
	vcvtsi2sd	xmm0, xmm4, eax
	vmovsd	qword ptr [rcx + 8*rsi + 8], xmm0
	movzx	eax, byte ptr [rdx + rsi + 2]
	vcvtsi2sd	xmm0, xmm4, eax
	vmovsd	qword ptr [rcx + 8*rsi + 16], xmm0
	movzx	eax, byte ptr [rdx + rsi + 3]
	vcvtsi2sd	xmm0, xmm4, eax
	vmovsd	qword ptr [rcx + 8*rsi + 24], xmm0
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_974
	jmp	.LBB0_1031
.LBB0_141:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB0_236
# %bb.142:
	cmp	esi, 11
	je	.LBB0_284
# %bb.143:
	cmp	esi, 12
	jne	.LBB0_1031
# %bb.144:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.145:
	mov	r9d, r8d
	cmp	r8d, 16
	jae	.LBB0_430
# %bb.146:
	xor	esi, esi
	jmp	.LBB0_786
.LBB0_147:
	cmp	esi, 2
	je	.LBB0_287
# %bb.148:
	cmp	esi, 3
	jne	.LBB0_1031
# %bb.149:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.150:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB0_151
# %bb.433:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB0_629
# %bb.434:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB0_629
.LBB0_151:
	xor	esi, esi
.LBB0_979:
	mov	rax, rsi
	not	rax
	add	rax, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_981
.LBB0_980:                              # =>This Inner Loop Header: Depth=1
	vcvttsd2si	ebx, qword ptr [rdx + 8*rsi]
	mov	byte ptr [rcx + rsi], bl
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_980
.LBB0_981:
	cmp	rax, 3
	jb	.LBB0_1031
.LBB0_982:                              # =>This Inner Loop Header: Depth=1
	vcvttsd2si	eax, qword ptr [rdx + 8*rsi]
	mov	byte ptr [rcx + rsi], al
	vcvttsd2si	eax, qword ptr [rdx + 8*rsi + 8]
	mov	byte ptr [rcx + rsi + 1], al
	vcvttsd2si	eax, qword ptr [rdx + 8*rsi + 16]
	mov	byte ptr [rcx + rsi + 2], al
	vcvttsd2si	eax, qword ptr [rdx + 8*rsi + 24]
	mov	byte ptr [rcx + rsi + 3], al
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_982
	jmp	.LBB0_1031
.LBB0_152:
	cmp	esi, 2
	je	.LBB0_290
# %bb.153:
	cmp	esi, 3
	jne	.LBB0_1031
# %bb.154:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.155:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB0_156
# %bb.436:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB0_632
# %bb.437:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB0_632
.LBB0_156:
	xor	esi, esi
.LBB0_987:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_989
.LBB0_988:                              # =>This Inner Loop Header: Depth=1
	vcvttss2si	eax, dword ptr [rdx + 4*rsi]
	mov	byte ptr [rcx + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_988
.LBB0_989:
	cmp	r8, 3
	jb	.LBB0_1031
.LBB0_990:                              # =>This Inner Loop Header: Depth=1
	vcvttss2si	eax, dword ptr [rdx + 4*rsi]
	mov	byte ptr [rcx + rsi], al
	vcvttss2si	eax, dword ptr [rdx + 4*rsi + 4]
	mov	byte ptr [rcx + rsi + 1], al
	vcvttss2si	eax, dword ptr [rdx + 4*rsi + 8]
	mov	byte ptr [rcx + rsi + 2], al
	vcvttss2si	eax, dword ptr [rdx + 4*rsi + 12]
	mov	byte ptr [rcx + rsi + 3], al
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_990
	jmp	.LBB0_1031
.LBB0_157:
	cmp	esi, 7
	je	.LBB0_293
# %bb.158:
	cmp	esi, 8
	jne	.LBB0_1031
# %bb.159:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.160:
	mov	r9d, r8d
	movabs	r11, -9223372036854775808
	cmp	r8d, 4
	jae	.LBB0_439
# %bb.161:
	xor	r14d, r14d
	jmp	.LBB0_641
.LBB0_162:
	cmp	esi, 7
	je	.LBB0_296
# %bb.163:
	cmp	esi, 8
	jne	.LBB0_1031
# %bb.164:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.165:
	mov	r9d, r8d
	cmp	r8d, 4
	jae	.LBB0_441
# %bb.166:
	xor	r14d, r14d
	jmp	.LBB0_649
.LBB0_167:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.168:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB0_169
# %bb.323:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB0_514
# %bb.324:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB0_514
.LBB0_169:
	xor	esi, esi
.LBB0_883:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_885
.LBB0_884:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + 4*rsi]
	mov	byte ptr [rcx + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_884
.LBB0_885:
	cmp	r8, 3
	jb	.LBB0_1031
.LBB0_886:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + 4*rsi]
	mov	byte ptr [rcx + rsi], al
	movzx	eax, byte ptr [rdx + 4*rsi + 4]
	mov	byte ptr [rcx + rsi + 1], al
	movzx	eax, byte ptr [rdx + 4*rsi + 8]
	mov	byte ptr [rcx + rsi + 2], al
	movzx	eax, byte ptr [rdx + 4*rsi + 12]
	mov	byte ptr [rcx + rsi + 3], al
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_886
	jmp	.LBB0_1031
.LBB0_170:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.171:
	mov	r9d, r8d
	cmp	r8d, 32
	jae	.LBB0_326
# %bb.172:
	xor	esi, esi
	jmp	.LBB0_599
.LBB0_173:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.174:
	mov	r9d, r8d
	cmp	r8d, 128
	jb	.LBB0_175
# %bb.329:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB0_517
# %bb.330:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB0_517
.LBB0_175:
	xor	esi, esi
.LBB0_891:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_893
.LBB0_892:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	mov	byte ptr [rcx + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_892
.LBB0_893:
	cmp	r8, 3
	jb	.LBB0_1031
.LBB0_894:                              # =>This Inner Loop Header: Depth=1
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
	jne	.LBB0_894
	jmp	.LBB0_1031
.LBB0_176:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.177:
	mov	r9d, r8d
	cmp	r8d, 64
	jb	.LBB0_178
# %bb.332:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB0_520
# %bb.333:
	lea	rax, [rcx + 2*r9]
	cmp	rax, rdx
	jbe	.LBB0_520
.LBB0_178:
	xor	esi, esi
.LBB0_710:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_712
.LBB0_711:                              # =>This Inner Loop Header: Depth=1
	movsx	eax, byte ptr [rdx + rsi]
	mov	word ptr [rcx + 2*rsi], ax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_711
.LBB0_712:
	cmp	r8, 3
	jb	.LBB0_1031
.LBB0_713:                              # =>This Inner Loop Header: Depth=1
	movsx	eax, byte ptr [rdx + rsi]
	mov	word ptr [rcx + 2*rsi], ax
	movsx	eax, byte ptr [rdx + rsi + 1]
	mov	word ptr [rcx + 2*rsi + 2], ax
	movsx	eax, byte ptr [rdx + rsi + 2]
	mov	word ptr [rcx + 2*rsi + 4], ax
	movsx	eax, byte ptr [rdx + rsi + 3]
	mov	word ptr [rcx + 2*rsi + 6], ax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_713
	jmp	.LBB0_1031
.LBB0_179:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.180:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB0_181
# %bb.335:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB0_523
# %bb.336:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB0_523
.LBB0_181:
	xor	esi, esi
.LBB0_899:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_901
.LBB0_900:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + 8*rsi]
	mov	byte ptr [rcx + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_900
.LBB0_901:
	cmp	r8, 3
	jb	.LBB0_1031
.LBB0_902:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + 8*rsi]
	mov	byte ptr [rcx + rsi], al
	movzx	eax, byte ptr [rdx + 8*rsi + 8]
	mov	byte ptr [rcx + rsi + 1], al
	movzx	eax, byte ptr [rdx + 8*rsi + 16]
	mov	byte ptr [rcx + rsi + 2], al
	movzx	eax, byte ptr [rdx + 8*rsi + 24]
	mov	byte ptr [rcx + rsi + 3], al
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_902
	jmp	.LBB0_1031
.LBB0_182:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.183:
	mov	r9d, r8d
	cmp	r8d, 16
	jae	.LBB0_338
# %bb.184:
	xor	esi, esi
	jmp	.LBB0_564
.LBB0_185:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.186:
	mov	r9d, r8d
	cmp	r8d, 64
	jb	.LBB0_187
# %bb.341:
	lea	rax, [rdx + 2*r9]
	cmp	rax, rcx
	jbe	.LBB0_526
# %bb.342:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB0_526
.LBB0_187:
	xor	esi, esi
.LBB0_907:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_909
.LBB0_908:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + 2*rsi]
	mov	byte ptr [rcx + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_908
.LBB0_909:
	cmp	r8, 3
	jb	.LBB0_1031
.LBB0_910:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + 2*rsi]
	mov	byte ptr [rcx + rsi], al
	movzx	eax, byte ptr [rdx + 2*rsi + 2]
	mov	byte ptr [rcx + rsi + 1], al
	movzx	eax, byte ptr [rdx + 2*rsi + 4]
	mov	byte ptr [rcx + rsi + 2], al
	movzx	eax, byte ptr [rdx + 2*rsi + 6]
	mov	byte ptr [rcx + rsi + 3], al
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_910
	jmp	.LBB0_1031
.LBB0_188:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.189:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB0_190
# %bb.344:
	lea	rax, [rdx + 2*r9]
	cmp	rax, rcx
	jbe	.LBB0_529
# %bb.345:
	lea	rax, [rcx + 2*r9]
	cmp	rax, rdx
	jbe	.LBB0_529
.LBB0_190:
	xor	esi, esi
.LBB0_682:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_684
.LBB0_683:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 2*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_683
.LBB0_684:
	cmp	r8, 3
	jb	.LBB0_1031
.LBB0_685:                              # =>This Inner Loop Header: Depth=1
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
	jne	.LBB0_685
	jmp	.LBB0_1031
.LBB0_191:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.192:
	mov	r9d, r8d
	cmp	r8d, 64
	jb	.LBB0_193
# %bb.347:
	lea	rax, [rdx + 2*r9]
	cmp	rax, rcx
	jbe	.LBB0_531
# %bb.348:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB0_531
.LBB0_193:
	xor	esi, esi
.LBB0_915:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_917
.LBB0_916:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + 2*rsi]
	mov	byte ptr [rcx + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_916
.LBB0_917:
	cmp	r8, 3
	jb	.LBB0_1031
.LBB0_918:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + 2*rsi]
	mov	byte ptr [rcx + rsi], al
	movzx	eax, byte ptr [rdx + 2*rsi + 2]
	mov	byte ptr [rcx + rsi + 1], al
	movzx	eax, byte ptr [rdx + 2*rsi + 4]
	mov	byte ptr [rcx + rsi + 2], al
	movzx	eax, byte ptr [rdx + 2*rsi + 6]
	mov	byte ptr [rcx + rsi + 3], al
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_918
	jmp	.LBB0_1031
.LBB0_194:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.195:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB0_196
# %bb.350:
	lea	rax, [rdx + 2*r9]
	cmp	rax, rcx
	jbe	.LBB0_534
# %bb.351:
	lea	rax, [rcx + 2*r9]
	cmp	rax, rdx
	jbe	.LBB0_534
.LBB0_196:
	xor	esi, esi
.LBB0_692:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_694
.LBB0_693:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 2*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_693
.LBB0_694:
	cmp	r8, 3
	jb	.LBB0_1031
.LBB0_695:                              # =>This Inner Loop Header: Depth=1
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
	jne	.LBB0_695
	jmp	.LBB0_1031
.LBB0_197:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.198:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB0_199
# %bb.353:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB0_536
# %bb.354:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB0_536
.LBB0_199:
	xor	esi, esi
.LBB0_923:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_925
.LBB0_924:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + 8*rsi]
	mov	byte ptr [rcx + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_924
.LBB0_925:
	cmp	r8, 3
	jb	.LBB0_1031
.LBB0_926:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + 8*rsi]
	mov	byte ptr [rcx + rsi], al
	movzx	eax, byte ptr [rdx + 8*rsi + 8]
	mov	byte ptr [rcx + rsi + 1], al
	movzx	eax, byte ptr [rdx + 8*rsi + 16]
	mov	byte ptr [rcx + rsi + 2], al
	movzx	eax, byte ptr [rdx + 8*rsi + 24]
	mov	byte ptr [rcx + rsi + 3], al
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_926
	jmp	.LBB0_1031
.LBB0_200:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.201:
	mov	r9d, r8d
	cmp	r8d, 16
	jae	.LBB0_356
# %bb.202:
	xor	esi, esi
	jmp	.LBB0_604
.LBB0_203:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.204:
	mov	r9d, r8d
	cmp	r8d, 128
	jb	.LBB0_205
# %bb.359:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB0_539
# %bb.360:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB0_539
.LBB0_205:
	xor	esi, esi
.LBB0_931:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_933
.LBB0_932:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	mov	byte ptr [rcx + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_932
.LBB0_933:
	cmp	r8, 3
	jb	.LBB0_1031
.LBB0_934:                              # =>This Inner Loop Header: Depth=1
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
	jne	.LBB0_934
	jmp	.LBB0_1031
.LBB0_206:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.207:
	mov	r9d, r8d
	cmp	r8d, 64
	jb	.LBB0_208
# %bb.362:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB0_542
# %bb.363:
	lea	rax, [rcx + 2*r9]
	cmp	rax, rdx
	jbe	.LBB0_542
.LBB0_208:
	xor	esi, esi
.LBB0_718:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_720
.LBB0_719:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	mov	word ptr [rcx + 2*rsi], ax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_719
.LBB0_720:
	cmp	r8, 3
	jb	.LBB0_1031
.LBB0_721:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	mov	word ptr [rcx + 2*rsi], ax
	movzx	eax, byte ptr [rdx + rsi + 1]
	mov	word ptr [rcx + 2*rsi + 2], ax
	movzx	eax, byte ptr [rdx + rsi + 2]
	mov	word ptr [rcx + 2*rsi + 4], ax
	movzx	eax, byte ptr [rdx + rsi + 3]
	mov	word ptr [rcx + 2*rsi + 6], ax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_721
	jmp	.LBB0_1031
.LBB0_209:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.210:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB0_211
# %bb.365:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB0_545
# %bb.366:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB0_545
.LBB0_211:
	xor	esi, esi
.LBB0_939:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_941
.LBB0_940:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + 4*rsi]
	mov	byte ptr [rcx + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_940
.LBB0_941:
	cmp	r8, 3
	jb	.LBB0_1031
.LBB0_942:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + 4*rsi]
	mov	byte ptr [rcx + rsi], al
	movzx	eax, byte ptr [rdx + 4*rsi + 4]
	mov	byte ptr [rcx + rsi + 1], al
	movzx	eax, byte ptr [rdx + 4*rsi + 8]
	mov	byte ptr [rcx + rsi + 2], al
	movzx	eax, byte ptr [rdx + 4*rsi + 12]
	mov	byte ptr [rcx + rsi + 3], al
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_942
	jmp	.LBB0_1031
.LBB0_212:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.213:
	mov	r9d, r8d
	cmp	r8d, 32
	jae	.LBB0_368
# %bb.214:
	xor	esi, esi
	jmp	.LBB0_569
.LBB0_215:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.216:
	mov	r9d, r8d
	cmp	r8d, 16
	jae	.LBB0_371
# %bb.217:
	xor	esi, esi
	jmp	.LBB0_609
.LBB0_218:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.219:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB0_220
# %bb.374:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB0_548
# %bb.375:
	lea	rax, [rcx + 8*r9]
	cmp	rax, rdx
	jbe	.LBB0_548
.LBB0_220:
	xor	esi, esi
.LBB0_726:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_728
.LBB0_727:                              # =>This Inner Loop Header: Depth=1
	movsx	rax, byte ptr [rdx + rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_727
.LBB0_728:
	cmp	r8, 3
	jb	.LBB0_1031
.LBB0_729:                              # =>This Inner Loop Header: Depth=1
	movsx	rax, byte ptr [rdx + rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	movsx	rax, byte ptr [rdx + rsi + 1]
	mov	qword ptr [rcx + 8*rsi + 8], rax
	movsx	rax, byte ptr [rdx + rsi + 2]
	mov	qword ptr [rcx + 8*rsi + 16], rax
	movsx	rax, byte ptr [rdx + rsi + 3]
	mov	qword ptr [rcx + 8*rsi + 24], rax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_729
	jmp	.LBB0_1031
.LBB0_221:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.222:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB0_223
# %bb.377:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB0_551
# %bb.378:
	lea	rax, [rcx + 8*r9]
	cmp	rax, rdx
	jbe	.LBB0_551
.LBB0_223:
	xor	esi, esi
.LBB0_734:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_736
.LBB0_735:                              # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rdx + 8*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_735
.LBB0_736:
	cmp	r8, 3
	jb	.LBB0_1031
.LBB0_737:                              # =>This Inner Loop Header: Depth=1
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
	jne	.LBB0_737
	jmp	.LBB0_1031
.LBB0_224:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.225:
	mov	r9d, r8d
	cmp	r8d, 16
	jae	.LBB0_380
# %bb.226:
	xor	esi, esi
	jmp	.LBB0_614
.LBB0_227:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.228:
	mov	r9d, r8d
	cmp	r8d, 16
	jae	.LBB0_383
# %bb.229:
	xor	esi, esi
	jmp	.LBB0_619
.LBB0_230:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.231:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB0_232
# %bb.386:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB0_554
# %bb.387:
	lea	rax, [rcx + 8*r9]
	cmp	rax, rdx
	jbe	.LBB0_554
.LBB0_232:
	xor	esi, esi
.LBB0_947:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_949
.LBB0_948:                              # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rdx + 8*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_948
.LBB0_949:
	cmp	r8, 3
	jb	.LBB0_1031
.LBB0_950:                              # =>This Inner Loop Header: Depth=1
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
	jne	.LBB0_950
	jmp	.LBB0_1031
.LBB0_233:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.234:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB0_235
# %bb.389:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB0_557
# %bb.390:
	lea	rax, [rcx + 8*r9]
	cmp	rax, rdx
	jbe	.LBB0_557
.LBB0_235:
	xor	esi, esi
.LBB0_742:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_744
.LBB0_743:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_743
.LBB0_744:
	cmp	r8, 3
	jb	.LBB0_1031
.LBB0_745:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	movzx	eax, byte ptr [rdx + rsi + 1]
	mov	qword ptr [rcx + 8*rsi + 8], rax
	movzx	eax, byte ptr [rdx + rsi + 2]
	mov	qword ptr [rcx + 8*rsi + 16], rax
	movzx	eax, byte ptr [rdx + rsi + 3]
	mov	qword ptr [rcx + 8*rsi + 24], rax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_745
	jmp	.LBB0_1031
.LBB0_236:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.237:
	mov	r9d, r8d
	cmp	r8d, 16
	jae	.LBB0_392
# %bb.238:
	xor	esi, esi
	jmp	.LBB0_574
.LBB0_239:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.240:
	mov	r9d, r8d
	cmp	r8d, 16
	jae	.LBB0_443
# %bb.241:
	xor	esi, esi
	jmp	.LBB0_791
.LBB0_242:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.243:
	mov	r9d, r8d
	cmp	r8d, 16
	jae	.LBB0_446
# %bb.244:
	xor	esi, esi
	jmp	.LBB0_796
.LBB0_245:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.246:
	mov	r9d, r8d
	cmp	r8d, 32
	jae	.LBB0_449
# %bb.247:
	xor	esi, esi
	jmp	.LBB0_801
.LBB0_248:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.249:
	mov	r9d, r8d
	cmp	r8d, 32
	jae	.LBB0_452
# %bb.250:
	xor	esi, esi
	jmp	.LBB0_806
.LBB0_251:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.252:
	mov	r9d, r8d
	cmp	r8d, 16
	jae	.LBB0_455
# %bb.253:
	xor	esi, esi
	jmp	.LBB0_811
.LBB0_254:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.255:
	mov	r9d, r8d
	cmp	r8d, 16
	jae	.LBB0_458
# %bb.256:
	xor	esi, esi
	jmp	.LBB0_816
.LBB0_257:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.258:
	mov	r9d, r8d
	cmp	r8d, 16
	jae	.LBB0_461
# %bb.259:
	xor	esi, esi
	jmp	.LBB0_821
.LBB0_260:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.261:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB0_262
# %bb.464:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB0_651
# %bb.465:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB0_651
.LBB0_262:
	xor	esi, esi
.LBB0_995:
	mov	rax, rsi
	not	rax
	add	rax, r9
	mov	rdi, r9
	and	rdi, 7
	je	.LBB0_997
.LBB0_996:                              # =>This Inner Loop Header: Depth=1
	mov	ebx, dword ptr [rdx + 4*rsi]
	mov	dword ptr [rcx + 4*rsi], ebx
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_996
.LBB0_997:
	cmp	rax, 7
	jb	.LBB0_1031
.LBB0_998:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	mov	eax, dword ptr [rdx + 4*rsi + 4]
	mov	dword ptr [rcx + 4*rsi + 4], eax
	mov	eax, dword ptr [rdx + 4*rsi + 8]
	mov	dword ptr [rcx + 4*rsi + 8], eax
	mov	eax, dword ptr [rdx + 4*rsi + 12]
	mov	dword ptr [rcx + 4*rsi + 12], eax
	mov	eax, dword ptr [rdx + 4*rsi + 16]
	mov	dword ptr [rcx + 4*rsi + 16], eax
	mov	eax, dword ptr [rdx + 4*rsi + 20]
	mov	dword ptr [rcx + 4*rsi + 20], eax
	mov	eax, dword ptr [rdx + 4*rsi + 24]
	mov	dword ptr [rcx + 4*rsi + 24], eax
	mov	eax, dword ptr [rdx + 4*rsi + 28]
	mov	dword ptr [rcx + 4*rsi + 28], eax
	add	rsi, 8
	cmp	r9, rsi
	jne	.LBB0_998
	jmp	.LBB0_1031
.LBB0_263:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.264:
	mov	r9d, r8d
	cmp	r8d, 32
	jae	.LBB0_467
# %bb.265:
	xor	esi, esi
	jmp	.LBB0_826
.LBB0_266:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.267:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB0_268
# %bb.470:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB0_654
# %bb.471:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB0_654
.LBB0_268:
	xor	esi, esi
.LBB0_1003:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_1005
.LBB0_1004:                             # =>This Inner Loop Header: Depth=1
	movsx	eax, byte ptr [rdx + rsi]
	vcvtsi2ss	xmm0, xmm4, eax
	vmovss	dword ptr [rcx + 4*rsi], xmm0
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_1004
.LBB0_1005:
	cmp	r8, 3
	jb	.LBB0_1031
.LBB0_1006:                             # =>This Inner Loop Header: Depth=1
	movsx	eax, byte ptr [rdx + rsi]
	vcvtsi2ss	xmm0, xmm4, eax
	vmovss	dword ptr [rcx + 4*rsi], xmm0
	movsx	eax, byte ptr [rdx + rsi + 1]
	vcvtsi2ss	xmm0, xmm4, eax
	vmovss	dword ptr [rcx + 4*rsi + 4], xmm0
	movsx	eax, byte ptr [rdx + rsi + 2]
	vcvtsi2ss	xmm0, xmm4, eax
	vmovss	dword ptr [rcx + 4*rsi + 8], xmm0
	movsx	eax, byte ptr [rdx + rsi + 3]
	vcvtsi2ss	xmm0, xmm4, eax
	vmovss	dword ptr [rcx + 4*rsi + 12], xmm0
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_1006
	jmp	.LBB0_1031
.LBB0_269:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.270:
	mov	r9d, r8d
	cmp	r8d, 4
	jae	.LBB0_473
# %bb.271:
	xor	esi, esi
	jmp	.LBB0_665
.LBB0_272:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.273:
	mov	r9d, r8d
	cmp	r8d, 32
	jae	.LBB0_475
# %bb.274:
	xor	esi, esi
	jmp	.LBB0_831
.LBB0_275:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.276:
	mov	r9d, r8d
	cmp	r8d, 32
	jae	.LBB0_478
# %bb.277:
	xor	esi, esi
	jmp	.LBB0_836
.LBB0_278:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.279:
	mov	r9d, r8d
	cmp	r8d, 16
	jae	.LBB0_481
# %bb.280:
	xor	esi, esi
	jmp	.LBB0_841
.LBB0_281:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.282:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB0_283
# %bb.484:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB0_667
# %bb.485:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB0_667
.LBB0_283:
	xor	esi, esi
.LBB0_1011:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_1013
.LBB0_1012:                             # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	vcvtsi2ss	xmm0, xmm4, eax
	vmovss	dword ptr [rcx + 4*rsi], xmm0
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_1012
.LBB0_1013:
	cmp	r8, 3
	jb	.LBB0_1031
.LBB0_1014:                             # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	vcvtsi2ss	xmm0, xmm4, eax
	vmovss	dword ptr [rcx + 4*rsi], xmm0
	movzx	eax, byte ptr [rdx + rsi + 1]
	vcvtsi2ss	xmm0, xmm4, eax
	vmovss	dword ptr [rcx + 4*rsi + 4], xmm0
	movzx	eax, byte ptr [rdx + rsi + 2]
	vcvtsi2ss	xmm0, xmm4, eax
	vmovss	dword ptr [rcx + 4*rsi + 8], xmm0
	movzx	eax, byte ptr [rdx + rsi + 3]
	vcvtsi2ss	xmm0, xmm4, eax
	vmovss	dword ptr [rcx + 4*rsi + 12], xmm0
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_1014
	jmp	.LBB0_1031
.LBB0_284:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.285:
	mov	r9d, r8d
	cmp	r8d, 32
	jae	.LBB0_487
# %bb.286:
	xor	esi, esi
	jmp	.LBB0_846
.LBB0_287:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.288:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB0_289
# %bb.490:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB0_670
# %bb.491:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB0_670
.LBB0_289:
	xor	esi, esi
.LBB0_1019:
	mov	rax, rsi
	not	rax
	add	rax, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_1021
.LBB0_1020:                             # =>This Inner Loop Header: Depth=1
	vcvttsd2si	ebx, qword ptr [rdx + 8*rsi]
	mov	byte ptr [rcx + rsi], bl
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_1020
.LBB0_1021:
	cmp	rax, 3
	jb	.LBB0_1031
.LBB0_1022:                             # =>This Inner Loop Header: Depth=1
	vcvttsd2si	eax, qword ptr [rdx + 8*rsi]
	mov	byte ptr [rcx + rsi], al
	vcvttsd2si	eax, qword ptr [rdx + 8*rsi + 8]
	mov	byte ptr [rcx + rsi + 1], al
	vcvttsd2si	eax, qword ptr [rdx + 8*rsi + 16]
	mov	byte ptr [rcx + rsi + 2], al
	vcvttsd2si	eax, qword ptr [rdx + 8*rsi + 24]
	mov	byte ptr [rcx + rsi + 3], al
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_1022
	jmp	.LBB0_1031
.LBB0_290:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.291:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB0_292
# %bb.493:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB0_673
# %bb.494:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB0_673
.LBB0_292:
	xor	esi, esi
.LBB0_1027:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_1029
.LBB0_1028:                             # =>This Inner Loop Header: Depth=1
	vcvttss2si	eax, dword ptr [rdx + 4*rsi]
	mov	byte ptr [rcx + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_1028
.LBB0_1029:
	cmp	r8, 3
	jb	.LBB0_1031
.LBB0_1030:                             # =>This Inner Loop Header: Depth=1
	vcvttss2si	eax, dword ptr [rdx + 4*rsi]
	mov	byte ptr [rcx + rsi], al
	vcvttss2si	eax, dword ptr [rdx + 4*rsi + 4]
	mov	byte ptr [rcx + rsi + 1], al
	vcvttss2si	eax, dword ptr [rdx + 4*rsi + 8]
	mov	byte ptr [rcx + rsi + 2], al
	vcvttss2si	eax, dword ptr [rdx + 4*rsi + 12]
	mov	byte ptr [rcx + rsi + 3], al
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_1030
	jmp	.LBB0_1031
.LBB0_293:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.294:
	mov	r9d, r8d
	cmp	r8d, 16
	jae	.LBB0_496
# %bb.295:
	xor	esi, esi
	jmp	.LBB0_700
.LBB0_296:
	test	r8d, r8d
	jle	.LBB0_1031
# %bb.297:
	mov	r9d, r8d
	cmp	r8d, 32
	jae	.LBB0_499
# %bb.298:
	xor	esi, esi
	jmp	.LBB0_705
.LBB0_305:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_575
# %bb.306:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_307:                              # =>This Inner Loop Header: Depth=1
	vmovups	xmm0, xmmword ptr [rdx + 8*rdi]
	vmovups	xmm1, xmmword ptr [rdx + 8*rdi + 32]
	vmovups	xmm2, xmmword ptr [rdx + 8*rdi + 64]
	vmovups	xmm3, xmmword ptr [rdx + 8*rdi + 96]
	vshufps	xmm0, xmm0, xmmword ptr [rdx + 8*rdi + 16], 136 # xmm0 = xmm0[0,2],mem[0,2]
	vshufps	xmm1, xmm1, xmmword ptr [rdx + 8*rdi + 48], 136 # xmm1 = xmm1[0,2],mem[0,2]
	vshufps	xmm2, xmm2, xmmword ptr [rdx + 8*rdi + 80], 136 # xmm2 = xmm2[0,2],mem[0,2]
	vshufps	xmm3, xmm3, xmmword ptr [rdx + 8*rdi + 112], 136 # xmm3 = xmm3[0,2],mem[0,2]
	vmovups	xmmword ptr [rcx + 4*rdi], xmm0
	vmovups	xmmword ptr [rcx + 4*rdi + 16], xmm1
	vmovups	xmmword ptr [rcx + 4*rdi + 32], xmm2
	vmovups	xmmword ptr [rcx + 4*rdi + 48], xmm3
	vmovups	xmm0, xmmword ptr [rdx + 8*rdi + 128]
	vmovups	xmm1, xmmword ptr [rdx + 8*rdi + 160]
	vmovups	xmm2, xmmword ptr [rdx + 8*rdi + 192]
	vmovups	xmm3, xmmword ptr [rdx + 8*rdi + 224]
	vshufps	xmm0, xmm0, xmmword ptr [rdx + 8*rdi + 144], 136 # xmm0 = xmm0[0,2],mem[0,2]
	vshufps	xmm1, xmm1, xmmword ptr [rdx + 8*rdi + 176], 136 # xmm1 = xmm1[0,2],mem[0,2]
	vshufps	xmm2, xmm2, xmmword ptr [rdx + 8*rdi + 208], 136 # xmm2 = xmm2[0,2],mem[0,2]
	vshufps	xmm3, xmm3, xmmword ptr [rdx + 8*rdi + 240], 136 # xmm3 = xmm3[0,2],mem[0,2]
	vmovups	xmmword ptr [rcx + 4*rdi + 64], xmm0
	vmovups	xmmword ptr [rcx + 4*rdi + 80], xmm1
	vmovups	xmmword ptr [rcx + 4*rdi + 96], xmm2
	vmovups	xmmword ptr [rcx + 4*rdi + 112], xmm3
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_307
	jmp	.LBB0_576
.LBB0_308:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB0_580
# %bb.309:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_310:                              # =>This Inner Loop Header: Depth=1
	vpmovzxwd	ymm0, xmmword ptr [rdx + 2*rdi] # ymm0 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	vpmovzxwd	ymm1, xmmword ptr [rdx + 2*rdi + 16] # ymm1 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	vpmovzxwd	ymm2, xmmword ptr [rdx + 2*rdi + 32] # ymm2 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	vpmovzxwd	ymm3, xmmword ptr [rdx + 2*rdi + 48] # ymm3 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	vmovdqu	ymmword ptr [rcx + 4*rdi], ymm0
	vmovdqu	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovdqu	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovdqu	ymmword ptr [rcx + 4*rdi + 96], ymm3
	vpmovzxwd	ymm0, xmmword ptr [rdx + 2*rdi + 64] # ymm0 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	vpmovzxwd	ymm1, xmmword ptr [rdx + 2*rdi + 80] # ymm1 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	vpmovzxwd	ymm2, xmmword ptr [rdx + 2*rdi + 96] # ymm2 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	vpmovzxwd	ymm3, xmmword ptr [rdx + 2*rdi + 112] # ymm3 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	vmovdqu	ymmword ptr [rcx + 4*rdi + 128], ymm0
	vmovdqu	ymmword ptr [rcx + 4*rdi + 160], ymm1
	vmovdqu	ymmword ptr [rcx + 4*rdi + 192], ymm2
	vmovdqu	ymmword ptr [rcx + 4*rdi + 224], ymm3
	add	rdi, 64
	add	rax, 2
	jne	.LBB0_310
	jmp	.LBB0_581
.LBB0_311:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB0_585
# %bb.312:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_313:                              # =>This Inner Loop Header: Depth=1
	vpmovsxwd	ymm0, xmmword ptr [rdx + 2*rdi]
	vpmovsxwd	ymm1, xmmword ptr [rdx + 2*rdi + 16]
	vpmovsxwd	ymm2, xmmword ptr [rdx + 2*rdi + 32]
	vpmovsxwd	ymm3, xmmword ptr [rdx + 2*rdi + 48]
	vmovdqu	ymmword ptr [rcx + 4*rdi], ymm0
	vmovdqu	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovdqu	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovdqu	ymmword ptr [rcx + 4*rdi + 96], ymm3
	vpmovsxwd	ymm0, xmmword ptr [rdx + 2*rdi + 64]
	vpmovsxwd	ymm1, xmmword ptr [rdx + 2*rdi + 80]
	vpmovsxwd	ymm2, xmmword ptr [rdx + 2*rdi + 96]
	vpmovsxwd	ymm3, xmmword ptr [rdx + 2*rdi + 112]
	vmovdqu	ymmword ptr [rcx + 4*rdi + 128], ymm0
	vmovdqu	ymmword ptr [rcx + 4*rdi + 160], ymm1
	vmovdqu	ymmword ptr [rcx + 4*rdi + 192], ymm2
	vmovdqu	ymmword ptr [rcx + 4*rdi + 224], ymm3
	add	rdi, 64
	add	rax, 2
	jne	.LBB0_313
	jmp	.LBB0_586
.LBB0_314:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_590
# %bb.315:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_316:                              # =>This Inner Loop Header: Depth=1
	vmovups	xmm0, xmmword ptr [rdx + 8*rdi]
	vmovups	xmm1, xmmword ptr [rdx + 8*rdi + 32]
	vmovups	xmm2, xmmword ptr [rdx + 8*rdi + 64]
	vmovups	xmm3, xmmword ptr [rdx + 8*rdi + 96]
	vshufps	xmm0, xmm0, xmmword ptr [rdx + 8*rdi + 16], 136 # xmm0 = xmm0[0,2],mem[0,2]
	vshufps	xmm1, xmm1, xmmword ptr [rdx + 8*rdi + 48], 136 # xmm1 = xmm1[0,2],mem[0,2]
	vshufps	xmm2, xmm2, xmmword ptr [rdx + 8*rdi + 80], 136 # xmm2 = xmm2[0,2],mem[0,2]
	vshufps	xmm3, xmm3, xmmword ptr [rdx + 8*rdi + 112], 136 # xmm3 = xmm3[0,2],mem[0,2]
	vmovups	xmmword ptr [rcx + 4*rdi], xmm0
	vmovups	xmmword ptr [rcx + 4*rdi + 16], xmm1
	vmovups	xmmword ptr [rcx + 4*rdi + 32], xmm2
	vmovups	xmmword ptr [rcx + 4*rdi + 48], xmm3
	vmovups	xmm0, xmmword ptr [rdx + 8*rdi + 128]
	vmovups	xmm1, xmmword ptr [rdx + 8*rdi + 160]
	vmovups	xmm2, xmmword ptr [rdx + 8*rdi + 192]
	vmovups	xmm3, xmmword ptr [rdx + 8*rdi + 224]
	vshufps	xmm0, xmm0, xmmword ptr [rdx + 8*rdi + 144], 136 # xmm0 = xmm0[0,2],mem[0,2]
	vshufps	xmm1, xmm1, xmmword ptr [rdx + 8*rdi + 176], 136 # xmm1 = xmm1[0,2],mem[0,2]
	vshufps	xmm2, xmm2, xmmword ptr [rdx + 8*rdi + 208], 136 # xmm2 = xmm2[0,2],mem[0,2]
	vshufps	xmm3, xmm3, xmmword ptr [rdx + 8*rdi + 240], 136 # xmm3 = xmm3[0,2],mem[0,2]
	vmovups	xmmword ptr [rcx + 4*rdi + 64], xmm0
	vmovups	xmmword ptr [rcx + 4*rdi + 80], xmm1
	vmovups	xmmword ptr [rcx + 4*rdi + 96], xmm2
	vmovups	xmmword ptr [rcx + 4*rdi + 112], xmm3
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_316
	jmp	.LBB0_591
.LBB0_326:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB0_595
# %bb.327:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vmovdqa	ymm0, ymmword ptr [rip + .LCPI0_11] # ymm0 = [0,1,4,5,8,9,12,13,8,9,12,13,12,13,14,15,16,17,20,21,24,25,28,29,24,25,28,29,28,29,30,31]
.LBB0_328:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm1, ymmword ptr [rdx + 4*rdi]
	vmovdqu	ymm2, ymmword ptr [rdx + 4*rdi + 32]
	vmovdqu	ymm3, ymmword ptr [rdx + 4*rdi + 64]
	vmovdqu	ymm4, ymmword ptr [rdx + 4*rdi + 96]
	vpshufb	ymm1, ymm1, ymm0
	vpermq	ymm1, ymm1, 232                 # ymm1 = ymm1[0,2,2,3]
	vpshufb	ymm2, ymm2, ymm0
	vpermq	ymm2, ymm2, 232                 # ymm2 = ymm2[0,2,2,3]
	vpshufb	ymm3, ymm3, ymm0
	vpermq	ymm3, ymm3, 232                 # ymm3 = ymm3[0,2,2,3]
	vpshufb	ymm4, ymm4, ymm0
	vpermq	ymm4, ymm4, 232                 # ymm4 = ymm4[0,2,2,3]
	vmovdqu	xmmword ptr [rcx + 2*rdi], xmm1
	vmovdqu	xmmword ptr [rcx + 2*rdi + 16], xmm2
	vmovdqu	xmmword ptr [rcx + 2*rdi + 32], xmm3
	vmovdqu	xmmword ptr [rcx + 2*rdi + 48], xmm4
	vmovdqu	ymm1, ymmword ptr [rdx + 4*rdi + 128]
	vmovdqu	ymm2, ymmword ptr [rdx + 4*rdi + 160]
	vmovdqu	ymm3, ymmword ptr [rdx + 4*rdi + 192]
	vmovdqu	ymm4, ymmword ptr [rdx + 4*rdi + 224]
	vpshufb	ymm1, ymm1, ymm0
	vpermq	ymm1, ymm1, 232                 # ymm1 = ymm1[0,2,2,3]
	vpshufb	ymm2, ymm2, ymm0
	vpermq	ymm2, ymm2, 232                 # ymm2 = ymm2[0,2,2,3]
	vpshufb	ymm3, ymm3, ymm0
	vpermq	ymm3, ymm3, 232                 # ymm3 = ymm3[0,2,2,3]
	vpshufb	ymm4, ymm4, ymm0
	vpermq	ymm4, ymm4, 232                 # ymm4 = ymm4[0,2,2,3]
	vmovdqu	xmmword ptr [rcx + 2*rdi + 64], xmm1
	vmovdqu	xmmword ptr [rcx + 2*rdi + 80], xmm2
	vmovdqu	xmmword ptr [rcx + 2*rdi + 96], xmm3
	vmovdqu	xmmword ptr [rcx + 2*rdi + 112], xmm4
	add	rdi, 64
	add	rax, 2
	jne	.LBB0_328
	jmp	.LBB0_596
.LBB0_338:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_560
# %bb.339:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vpxor	xmm0, xmm0, xmm0
.LBB0_340:                              # =>This Inner Loop Header: Depth=1
	vpblendw	xmm8, xmm0, xmmword ptr [rdx + 8*rdi], 17 # xmm8 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm2, xmm0, xmmword ptr [rdx + 8*rdi + 16], 17 # xmm2 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm3, xmm0, xmmword ptr [rdx + 8*rdi + 32], 17 # xmm3 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm4, xmm0, xmmword ptr [rdx + 8*rdi + 48], 17 # xmm4 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm5, xmm0, xmmword ptr [rdx + 8*rdi + 64], 17 # xmm5 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm6, xmm0, xmmword ptr [rdx + 8*rdi + 80], 17 # xmm6 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm7, xmm0, xmmword ptr [rdx + 8*rdi + 96], 17 # xmm7 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm1, xmm0, xmmword ptr [rdx + 8*rdi + 112], 17 # xmm1 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vinserti128	ymm1, ymm6, xmm1, 1
	vinserti128	ymm5, ymm5, xmm7, 1
	vpackusdw	ymm1, ymm5, ymm1
	vpackusdw	ymm1, ymm1, ymm0
	vinserti128	ymm2, ymm2, xmm4, 1
	vinserti128	ymm3, ymm8, xmm3, 1
	vpackusdw	ymm2, ymm3, ymm2
	vpackusdw	ymm2, ymm2, ymm0
	vpunpcklqdq	ymm1, ymm2, ymm1        # ymm1 = ymm2[0],ymm1[0],ymm2[2],ymm1[2]
	vpermq	ymm1, ymm1, 216                 # ymm1 = ymm1[0,2,1,3]
	vmovdqu	ymmword ptr [rcx + 2*rdi], ymm1
	vpblendw	xmm8, xmm0, xmmword ptr [rdx + 8*rdi + 128], 17 # xmm8 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm2, xmm0, xmmword ptr [rdx + 8*rdi + 144], 17 # xmm2 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm3, xmm0, xmmword ptr [rdx + 8*rdi + 160], 17 # xmm3 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm4, xmm0, xmmword ptr [rdx + 8*rdi + 176], 17 # xmm4 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm5, xmm0, xmmword ptr [rdx + 8*rdi + 192], 17 # xmm5 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm6, xmm0, xmmword ptr [rdx + 8*rdi + 208], 17 # xmm6 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm7, xmm0, xmmword ptr [rdx + 8*rdi + 224], 17 # xmm7 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm1, xmm0, xmmword ptr [rdx + 8*rdi + 240], 17 # xmm1 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vinserti128	ymm1, ymm6, xmm1, 1
	vinserti128	ymm5, ymm5, xmm7, 1
	vpackusdw	ymm1, ymm5, ymm1
	vpackusdw	ymm1, ymm1, ymm0
	vinserti128	ymm2, ymm2, xmm4, 1
	vinserti128	ymm3, ymm8, xmm3, 1
	vpackusdw	ymm2, ymm3, ymm2
	vpackusdw	ymm2, ymm2, ymm0
	vpunpcklqdq	ymm1, ymm2, ymm1        # ymm1 = ymm2[0],ymm1[0],ymm2[2],ymm1[2]
	vpermq	ymm1, ymm1, 216                 # ymm1 = ymm1[0,2,1,3]
	vmovdqu	ymmword ptr [rcx + 2*rdi + 32], ymm1
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_340
	jmp	.LBB0_561
.LBB0_356:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_600
# %bb.357:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vpxor	xmm0, xmm0, xmm0
.LBB0_358:                              # =>This Inner Loop Header: Depth=1
	vpblendw	xmm8, xmm0, xmmword ptr [rdx + 8*rdi], 17 # xmm8 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm2, xmm0, xmmword ptr [rdx + 8*rdi + 16], 17 # xmm2 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm3, xmm0, xmmword ptr [rdx + 8*rdi + 32], 17 # xmm3 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm4, xmm0, xmmword ptr [rdx + 8*rdi + 48], 17 # xmm4 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm5, xmm0, xmmword ptr [rdx + 8*rdi + 64], 17 # xmm5 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm6, xmm0, xmmword ptr [rdx + 8*rdi + 80], 17 # xmm6 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm7, xmm0, xmmword ptr [rdx + 8*rdi + 96], 17 # xmm7 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm1, xmm0, xmmword ptr [rdx + 8*rdi + 112], 17 # xmm1 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vinserti128	ymm1, ymm6, xmm1, 1
	vinserti128	ymm5, ymm5, xmm7, 1
	vpackusdw	ymm1, ymm5, ymm1
	vpackusdw	ymm1, ymm1, ymm0
	vinserti128	ymm2, ymm2, xmm4, 1
	vinserti128	ymm3, ymm8, xmm3, 1
	vpackusdw	ymm2, ymm3, ymm2
	vpackusdw	ymm2, ymm2, ymm0
	vpunpcklqdq	ymm1, ymm2, ymm1        # ymm1 = ymm2[0],ymm1[0],ymm2[2],ymm1[2]
	vpermq	ymm1, ymm1, 216                 # ymm1 = ymm1[0,2,1,3]
	vmovdqu	ymmword ptr [rcx + 2*rdi], ymm1
	vpblendw	xmm8, xmm0, xmmword ptr [rdx + 8*rdi + 128], 17 # xmm8 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm2, xmm0, xmmword ptr [rdx + 8*rdi + 144], 17 # xmm2 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm3, xmm0, xmmword ptr [rdx + 8*rdi + 160], 17 # xmm3 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm4, xmm0, xmmword ptr [rdx + 8*rdi + 176], 17 # xmm4 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm5, xmm0, xmmword ptr [rdx + 8*rdi + 192], 17 # xmm5 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm6, xmm0, xmmword ptr [rdx + 8*rdi + 208], 17 # xmm6 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm7, xmm0, xmmword ptr [rdx + 8*rdi + 224], 17 # xmm7 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm1, xmm0, xmmword ptr [rdx + 8*rdi + 240], 17 # xmm1 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vinserti128	ymm1, ymm6, xmm1, 1
	vinserti128	ymm5, ymm5, xmm7, 1
	vpackusdw	ymm1, ymm5, ymm1
	vpackusdw	ymm1, ymm1, ymm0
	vinserti128	ymm2, ymm2, xmm4, 1
	vinserti128	ymm3, ymm8, xmm3, 1
	vpackusdw	ymm2, ymm3, ymm2
	vpackusdw	ymm2, ymm2, ymm0
	vpunpcklqdq	ymm1, ymm2, ymm1        # ymm1 = ymm2[0],ymm1[0],ymm2[2],ymm1[2]
	vpermq	ymm1, ymm1, 216                 # ymm1 = ymm1[0,2,1,3]
	vmovdqu	ymmword ptr [rcx + 2*rdi + 32], ymm1
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_358
	jmp	.LBB0_601
.LBB0_368:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB0_565
# %bb.369:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vmovdqa	ymm0, ymmword ptr [rip + .LCPI0_11] # ymm0 = [0,1,4,5,8,9,12,13,8,9,12,13,12,13,14,15,16,17,20,21,24,25,28,29,24,25,28,29,28,29,30,31]
.LBB0_370:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm1, ymmword ptr [rdx + 4*rdi]
	vmovdqu	ymm2, ymmword ptr [rdx + 4*rdi + 32]
	vmovdqu	ymm3, ymmword ptr [rdx + 4*rdi + 64]
	vmovdqu	ymm4, ymmword ptr [rdx + 4*rdi + 96]
	vpshufb	ymm1, ymm1, ymm0
	vpermq	ymm1, ymm1, 232                 # ymm1 = ymm1[0,2,2,3]
	vpshufb	ymm2, ymm2, ymm0
	vpermq	ymm2, ymm2, 232                 # ymm2 = ymm2[0,2,2,3]
	vpshufb	ymm3, ymm3, ymm0
	vpermq	ymm3, ymm3, 232                 # ymm3 = ymm3[0,2,2,3]
	vpshufb	ymm4, ymm4, ymm0
	vpermq	ymm4, ymm4, 232                 # ymm4 = ymm4[0,2,2,3]
	vmovdqu	xmmword ptr [rcx + 2*rdi], xmm1
	vmovdqu	xmmword ptr [rcx + 2*rdi + 16], xmm2
	vmovdqu	xmmword ptr [rcx + 2*rdi + 32], xmm3
	vmovdqu	xmmword ptr [rcx + 2*rdi + 48], xmm4
	vmovdqu	ymm1, ymmword ptr [rdx + 4*rdi + 128]
	vmovdqu	ymm2, ymmword ptr [rdx + 4*rdi + 160]
	vmovdqu	ymm3, ymmword ptr [rdx + 4*rdi + 192]
	vmovdqu	ymm4, ymmword ptr [rdx + 4*rdi + 224]
	vpshufb	ymm1, ymm1, ymm0
	vpermq	ymm1, ymm1, 232                 # ymm1 = ymm1[0,2,2,3]
	vpshufb	ymm2, ymm2, ymm0
	vpermq	ymm2, ymm2, 232                 # ymm2 = ymm2[0,2,2,3]
	vpshufb	ymm3, ymm3, ymm0
	vpermq	ymm3, ymm3, 232                 # ymm3 = ymm3[0,2,2,3]
	vpshufb	ymm4, ymm4, ymm0
	vpermq	ymm4, ymm4, 232                 # ymm4 = ymm4[0,2,2,3]
	vmovdqu	xmmword ptr [rcx + 2*rdi + 64], xmm1
	vmovdqu	xmmword ptr [rcx + 2*rdi + 80], xmm2
	vmovdqu	xmmword ptr [rcx + 2*rdi + 96], xmm3
	vmovdqu	xmmword ptr [rcx + 2*rdi + 112], xmm4
	add	rdi, 64
	add	rax, 2
	jne	.LBB0_370
	jmp	.LBB0_566
.LBB0_371:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_605
# %bb.372:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_373:                              # =>This Inner Loop Header: Depth=1
	vpmovzxdq	ymm0, xmmword ptr [rdx + 4*rdi] # ymm0 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpmovzxdq	ymm1, xmmword ptr [rdx + 4*rdi + 16] # ymm1 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpmovzxdq	ymm2, xmmword ptr [rdx + 4*rdi + 32] # ymm2 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpmovzxdq	ymm3, xmmword ptr [rdx + 4*rdi + 48] # ymm3 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vmovdqu	ymmword ptr [rcx + 8*rdi], ymm0
	vmovdqu	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovdqu	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovdqu	ymmword ptr [rcx + 8*rdi + 96], ymm3
	vpmovzxdq	ymm0, xmmword ptr [rdx + 4*rdi + 64] # ymm0 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpmovzxdq	ymm1, xmmword ptr [rdx + 4*rdi + 80] # ymm1 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpmovzxdq	ymm2, xmmword ptr [rdx + 4*rdi + 96] # ymm2 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpmovzxdq	ymm3, xmmword ptr [rdx + 4*rdi + 112] # ymm3 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vmovdqu	ymmword ptr [rcx + 8*rdi + 128], ymm0
	vmovdqu	ymmword ptr [rcx + 8*rdi + 160], ymm1
	vmovdqu	ymmword ptr [rcx + 8*rdi + 192], ymm2
	vmovdqu	ymmword ptr [rcx + 8*rdi + 224], ymm3
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_373
	jmp	.LBB0_606
.LBB0_380:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_610
# %bb.381:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_382:                              # =>This Inner Loop Header: Depth=1
	vpmovzxwq	ymm0, qword ptr [rdx + 2*rdi] # ymm0 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	vpmovzxwq	ymm1, qword ptr [rdx + 2*rdi + 8] # ymm1 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	vpmovzxwq	ymm2, qword ptr [rdx + 2*rdi + 16] # ymm2 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	vpmovzxwq	ymm3, qword ptr [rdx + 2*rdi + 24] # ymm3 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	vmovdqu	ymmword ptr [rcx + 8*rdi], ymm0
	vmovdqu	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovdqu	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovdqu	ymmword ptr [rcx + 8*rdi + 96], ymm3
	vpmovzxwq	ymm0, qword ptr [rdx + 2*rdi + 32] # ymm0 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	vpmovzxwq	ymm1, qword ptr [rdx + 2*rdi + 40] # ymm1 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	vpmovzxwq	ymm2, qword ptr [rdx + 2*rdi + 48] # ymm2 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	vpmovzxwq	ymm3, qword ptr [rdx + 2*rdi + 56] # ymm3 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	vmovdqu	ymmword ptr [rcx + 8*rdi + 128], ymm0
	vmovdqu	ymmword ptr [rcx + 8*rdi + 160], ymm1
	vmovdqu	ymmword ptr [rcx + 8*rdi + 192], ymm2
	vmovdqu	ymmword ptr [rcx + 8*rdi + 224], ymm3
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_382
	jmp	.LBB0_611
.LBB0_383:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_615
# %bb.384:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_385:                              # =>This Inner Loop Header: Depth=1
	vpmovsxwq	ymm0, qword ptr [rdx + 2*rdi]
	vpmovsxwq	ymm1, qword ptr [rdx + 2*rdi + 8]
	vpmovsxwq	ymm2, qword ptr [rdx + 2*rdi + 16]
	vpmovsxwq	ymm3, qword ptr [rdx + 2*rdi + 24]
	vmovdqu	ymmword ptr [rcx + 8*rdi], ymm0
	vmovdqu	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovdqu	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovdqu	ymmword ptr [rcx + 8*rdi + 96], ymm3
	vpmovsxwq	ymm0, qword ptr [rdx + 2*rdi + 32]
	vpmovsxwq	ymm1, qword ptr [rdx + 2*rdi + 40]
	vpmovsxwq	ymm2, qword ptr [rdx + 2*rdi + 48]
	vpmovsxwq	ymm3, qword ptr [rdx + 2*rdi + 56]
	vmovdqu	ymmword ptr [rcx + 8*rdi + 128], ymm0
	vmovdqu	ymmword ptr [rcx + 8*rdi + 160], ymm1
	vmovdqu	ymmword ptr [rcx + 8*rdi + 192], ymm2
	vmovdqu	ymmword ptr [rcx + 8*rdi + 224], ymm3
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_385
	jmp	.LBB0_616
.LBB0_392:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_570
# %bb.393:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_394:                              # =>This Inner Loop Header: Depth=1
	vpmovsxdq	ymm0, xmmword ptr [rdx + 4*rdi]
	vpmovsxdq	ymm1, xmmword ptr [rdx + 4*rdi + 16]
	vpmovsxdq	ymm2, xmmword ptr [rdx + 4*rdi + 32]
	vpmovsxdq	ymm3, xmmword ptr [rdx + 4*rdi + 48]
	vmovdqu	ymmword ptr [rcx + 8*rdi], ymm0
	vmovdqu	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovdqu	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovdqu	ymmword ptr [rcx + 8*rdi + 96], ymm3
	vpmovsxdq	ymm0, xmmword ptr [rdx + 4*rdi + 64]
	vpmovsxdq	ymm1, xmmword ptr [rdx + 4*rdi + 80]
	vpmovsxdq	ymm2, xmmword ptr [rdx + 4*rdi + 96]
	vpmovsxdq	ymm3, xmmword ptr [rdx + 4*rdi + 112]
	vmovdqu	ymmword ptr [rcx + 8*rdi + 128], ymm0
	vmovdqu	ymmword ptr [rcx + 8*rdi + 160], ymm1
	vmovdqu	ymmword ptr [rcx + 8*rdi + 192], ymm2
	vmovdqu	ymmword ptr [rcx + 8*rdi + 224], ymm3
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_394
	jmp	.LBB0_571
.LBB0_502:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB0_847
# %bb.503:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_504:                              # =>This Inner Loop Header: Depth=1
	vmovups	ymm0, ymmword ptr [rdx + 4*rdi]
	vmovups	ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vmovups	ymm2, ymmword ptr [rdx + 4*rdi + 64]
	vmovups	ymm3, ymmword ptr [rdx + 4*rdi + 96]
	vmovups	ymmword ptr [rcx + 4*rdi], ymm0
	vmovups	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + 4*rdi + 96], ymm3
	vmovupd	ymm0, ymmword ptr [rdx + 4*rdi + 128]
	vmovupd	ymm1, ymmword ptr [rdx + 4*rdi + 160]
	vmovupd	ymm2, ymmword ptr [rdx + 4*rdi + 192]
	vmovupd	ymm3, ymmword ptr [rdx + 4*rdi + 224]
	vmovupd	ymmword ptr [rcx + 4*rdi + 128], ymm0
	vmovupd	ymmword ptr [rcx + 4*rdi + 160], ymm1
	vmovupd	ymmword ptr [rcx + 4*rdi + 192], ymm2
	vmovupd	ymmword ptr [rcx + 4*rdi + 224], ymm3
	add	rdi, 64
	add	rax, 2
	jne	.LBB0_504
	jmp	.LBB0_848
.LBB0_395:
	and	esi, -4
	xor	edi, edi
.LBB0_396:                              # =>This Inner Loop Header: Depth=1
	vcvttsd2si	rbx, qword ptr [rdx + 8*rdi]
	mov	dword ptr [rcx + 4*rdi], ebx
	vcvttsd2si	rbx, qword ptr [rdx + 8*rdi + 8]
	mov	dword ptr [rcx + 4*rdi + 4], ebx
	vcvttsd2si	rbx, qword ptr [rdx + 8*rdi + 16]
	mov	dword ptr [rcx + 4*rdi + 8], ebx
	vcvttsd2si	rbx, qword ptr [rdx + 8*rdi + 24]
	mov	dword ptr [rcx + 4*rdi + 12], ebx
	add	rdi, 4
	cmp	rsi, rdi
	jne	.LBB0_396
.LBB0_397:
	test	rax, rax
	je	.LBB0_1031
# %bb.398:
	lea	rcx, [rcx + 4*rdi]
	lea	rdx, [rdx + 8*rdi]
	xor	esi, esi
.LBB0_399:                              # =>This Inner Loop Header: Depth=1
	vcvttsd2si	rdi, qword ptr [rdx + 8*rsi]
	mov	dword ptr [rcx + 4*rsi], edi
	add	rsi, 1
	cmp	rax, rsi
	jne	.LBB0_399
	jmp	.LBB0_1031
.LBB0_505:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB0_855
# %bb.506:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_507:                              # =>This Inner Loop Header: Depth=1
	vpmovsxbd	ymm0, qword ptr [rdx + rdi]
	vpmovsxbd	ymm1, qword ptr [rdx + rdi + 8]
	vpmovsxbd	ymm2, qword ptr [rdx + rdi + 16]
	vpmovsxbd	ymm3, qword ptr [rdx + rdi + 24]
	vmovdqu	ymmword ptr [rcx + 4*rdi], ymm0
	vmovdqu	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovdqu	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovdqu	ymmword ptr [rcx + 4*rdi + 96], ymm3
	vpmovsxbd	ymm0, qword ptr [rdx + rdi + 32]
	vpmovsxbd	ymm1, qword ptr [rdx + rdi + 40]
	vpmovsxbd	ymm2, qword ptr [rdx + rdi + 48]
	vpmovsxbd	ymm3, qword ptr [rdx + rdi + 56]
	vmovdqu	ymmword ptr [rcx + 4*rdi + 128], ymm0
	vmovdqu	ymmword ptr [rcx + 4*rdi + 160], ymm1
	vmovdqu	ymmword ptr [rcx + 4*rdi + 192], ymm2
	vmovdqu	ymmword ptr [rcx + 4*rdi + 224], ymm3
	add	rdi, 64
	add	rax, 2
	jne	.LBB0_507
	jmp	.LBB0_856
.LBB0_400:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_746
# %bb.401:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vbroadcastss	xmm0, dword ptr [rip + .LCPI0_2] # xmm0 = [2.14748365E+9,2.14748365E+9,2.14748365E+9,2.14748365E+9]
	vbroadcastss	xmm1, dword ptr [rip + .LCPI0_3] # xmm1 = [2147483648,2147483648,2147483648,2147483648]
.LBB0_402:                              # =>This Inner Loop Header: Depth=1
	vmovups	xmm2, xmmword ptr [rdx + 4*rdi]
	vmovups	xmm3, xmmword ptr [rdx + 4*rdi + 16]
	vmovups	xmm4, xmmword ptr [rdx + 4*rdi + 32]
	vcmpltps	xmm5, xmm2, xmm0
	vsubps	xmm6, xmm2, xmm0
	vcvttps2dq	xmm6, xmm6
	vxorps	xmm6, xmm6, xmm1
	vcvttps2dq	xmm2, xmm2
	vblendvps	xmm2, xmm6, xmm2, xmm5
	vmovups	xmm5, xmmword ptr [rdx + 4*rdi + 48]
	vcmpltps	xmm6, xmm3, xmm0
	vsubps	xmm7, xmm3, xmm0
	vcvttps2dq	xmm7, xmm7
	vxorps	xmm7, xmm7, xmm1
	vcvttps2dq	xmm3, xmm3
	vblendvps	xmm3, xmm7, xmm3, xmm6
	vcmpltps	xmm6, xmm4, xmm0
	vsubps	xmm7, xmm4, xmm0
	vcvttps2dq	xmm7, xmm7
	vxorps	xmm7, xmm7, xmm1
	vcvttps2dq	xmm4, xmm4
	vblendvps	xmm4, xmm7, xmm4, xmm6
	vcmpltps	xmm6, xmm5, xmm0
	vsubps	xmm7, xmm5, xmm0
	vcvttps2dq	xmm7, xmm7
	vxorps	xmm7, xmm7, xmm1
	vcvttps2dq	xmm5, xmm5
	vblendvps	xmm5, xmm7, xmm5, xmm6
	vmovups	xmmword ptr [rcx + 4*rdi], xmm2
	vmovups	xmmword ptr [rcx + 4*rdi + 16], xmm3
	vmovups	xmmword ptr [rcx + 4*rdi + 32], xmm4
	vmovups	xmmword ptr [rcx + 4*rdi + 48], xmm5
	vmovups	xmm2, xmmword ptr [rdx + 4*rdi + 64]
	vmovups	xmm3, xmmword ptr [rdx + 4*rdi + 80]
	vmovups	xmm4, xmmword ptr [rdx + 4*rdi + 96]
	vcmpltps	xmm5, xmm2, xmm0
	vsubps	xmm6, xmm2, xmm0
	vcvttps2dq	xmm6, xmm6
	vxorps	xmm6, xmm6, xmm1
	vcvttps2dq	xmm2, xmm2
	vblendvps	xmm2, xmm6, xmm2, xmm5
	vmovups	xmm5, xmmword ptr [rdx + 4*rdi + 112]
	vcmpltps	xmm6, xmm3, xmm0
	vsubps	xmm7, xmm3, xmm0
	vcvttps2dq	xmm7, xmm7
	vxorps	xmm7, xmm7, xmm1
	vcvttps2dq	xmm3, xmm3
	vblendvps	xmm3, xmm7, xmm3, xmm6
	vcmpltps	xmm6, xmm4, xmm0
	vsubps	xmm7, xmm4, xmm0
	vcvttps2dq	xmm7, xmm7
	vxorps	xmm7, xmm7, xmm1
	vcvttps2dq	xmm4, xmm4
	vblendvps	xmm4, xmm7, xmm4, xmm6
	vcmpltps	xmm6, xmm5, xmm0
	vsubps	xmm7, xmm5, xmm0
	vcvttps2dq	xmm7, xmm7
	vxorps	xmm7, xmm7, xmm1
	vcvttps2dq	xmm5, xmm5
	vblendvps	xmm5, xmm7, xmm5, xmm6
	vmovups	xmmword ptr [rcx + 4*rdi + 64], xmm2
	vmovups	xmmword ptr [rcx + 4*rdi + 80], xmm3
	vmovups	xmmword ptr [rcx + 4*rdi + 96], xmm4
	vmovups	xmmword ptr [rcx + 4*rdi + 112], xmm5
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_402
	jmp	.LBB0_747
.LBB0_508:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB0_863
# %bb.509:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_510:                              # =>This Inner Loop Header: Depth=1
	vpmovzxbd	ymm0, qword ptr [rdx + rdi] # ymm0 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero,mem[4],zero,zero,zero,mem[5],zero,zero,zero,mem[6],zero,zero,zero,mem[7],zero,zero,zero
	vpmovzxbd	ymm1, qword ptr [rdx + rdi + 8] # ymm1 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero,mem[4],zero,zero,zero,mem[5],zero,zero,zero,mem[6],zero,zero,zero,mem[7],zero,zero,zero
	vpmovzxbd	ymm2, qword ptr [rdx + rdi + 16] # ymm2 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero,mem[4],zero,zero,zero,mem[5],zero,zero,zero,mem[6],zero,zero,zero,mem[7],zero,zero,zero
	vpmovzxbd	ymm3, qword ptr [rdx + rdi + 24] # ymm3 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero,mem[4],zero,zero,zero,mem[5],zero,zero,zero,mem[6],zero,zero,zero,mem[7],zero,zero,zero
	vmovdqu	ymmword ptr [rcx + 4*rdi], ymm0
	vmovdqu	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovdqu	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovdqu	ymmword ptr [rcx + 4*rdi + 96], ymm3
	vpmovzxbd	ymm0, qword ptr [rdx + rdi + 32] # ymm0 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero,mem[4],zero,zero,zero,mem[5],zero,zero,zero,mem[6],zero,zero,zero,mem[7],zero,zero,zero
	vpmovzxbd	ymm1, qword ptr [rdx + rdi + 40] # ymm1 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero,mem[4],zero,zero,zero,mem[5],zero,zero,zero,mem[6],zero,zero,zero,mem[7],zero,zero,zero
	vpmovzxbd	ymm2, qword ptr [rdx + rdi + 48] # ymm2 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero,mem[4],zero,zero,zero,mem[5],zero,zero,zero,mem[6],zero,zero,zero,mem[7],zero,zero,zero
	vpmovzxbd	ymm3, qword ptr [rdx + rdi + 56] # ymm3 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero,mem[4],zero,zero,zero,mem[5],zero,zero,zero,mem[6],zero,zero,zero,mem[7],zero,zero,zero
	vmovdqu	ymmword ptr [rcx + 4*rdi + 128], ymm0
	vmovdqu	ymmword ptr [rcx + 4*rdi + 160], ymm1
	vmovdqu	ymmword ptr [rcx + 4*rdi + 192], ymm2
	vmovdqu	ymmword ptr [rcx + 4*rdi + 224], ymm3
	add	rdi, 64
	add	rax, 2
	jne	.LBB0_510
	jmp	.LBB0_864
.LBB0_511:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB0_871
# %bb.512:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_513:                              # =>This Inner Loop Header: Depth=1
	vmovups	ymm0, ymmword ptr [rdx + 4*rdi]
	vmovups	ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vmovups	ymm2, ymmword ptr [rdx + 4*rdi + 64]
	vmovups	ymm3, ymmword ptr [rdx + 4*rdi + 96]
	vmovups	ymmword ptr [rcx + 4*rdi], ymm0
	vmovups	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + 4*rdi + 96], ymm3
	vmovupd	ymm0, ymmword ptr [rdx + 4*rdi + 128]
	vmovupd	ymm1, ymmword ptr [rdx + 4*rdi + 160]
	vmovupd	ymm2, ymmword ptr [rdx + 4*rdi + 192]
	vmovupd	ymm3, ymmword ptr [rdx + 4*rdi + 224]
	vmovupd	ymmword ptr [rcx + 4*rdi + 128], ymm0
	vmovupd	ymmword ptr [rcx + 4*rdi + 160], ymm1
	vmovupd	ymmword ptr [rcx + 4*rdi + 192], ymm2
	vmovupd	ymmword ptr [rcx + 4*rdi + 224], ymm3
	add	rdi, 64
	add	rax, 2
	jne	.LBB0_513
	jmp	.LBB0_872
.LBB0_406:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_751
# %bb.407:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_408:                              # =>This Inner Loop Header: Depth=1
	vcvtps2pd	ymm0, xmmword ptr [rdx + 4*rdi]
	vcvtps2pd	ymm1, xmmword ptr [rdx + 4*rdi + 16]
	vcvtps2pd	ymm2, xmmword ptr [rdx + 4*rdi + 32]
	vcvtps2pd	ymm3, xmmword ptr [rdx + 4*rdi + 48]
	vmovups	ymmword ptr [rcx + 8*rdi], ymm0
	vmovups	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + 8*rdi + 96], ymm3
	vcvtps2pd	ymm0, xmmword ptr [rdx + 4*rdi + 64]
	vcvtps2pd	ymm1, xmmword ptr [rdx + 4*rdi + 80]
	vcvtps2pd	ymm2, xmmword ptr [rdx + 4*rdi + 96]
	vcvtps2pd	ymm3, xmmword ptr [rdx + 4*rdi + 112]
	vmovupd	ymmword ptr [rcx + 8*rdi + 128], ymm0
	vmovupd	ymmword ptr [rcx + 8*rdi + 160], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 192], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 224], ymm3
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_408
	jmp	.LBB0_752
.LBB0_409:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_756
# %bb.410:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vpbroadcastq	ymm0, qword ptr [rip + .LCPI0_6] # ymm0 = [4841369599423283200,4841369599423283200,4841369599423283200,4841369599423283200]
.LBB0_411:                              # =>This Inner Loop Header: Depth=1
	vpmovzxdq	ymm1, xmmword ptr [rdx + 4*rdi] # ymm1 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpmovzxdq	ymm2, xmmword ptr [rdx + 4*rdi + 16] # ymm2 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpmovzxdq	ymm3, xmmword ptr [rdx + 4*rdi + 32] # ymm3 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpmovzxdq	ymm4, xmmword ptr [rdx + 4*rdi + 48] # ymm4 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpor	ymm1, ymm1, ymm0
	vsubpd	ymm1, ymm1, ymm0
	vpor	ymm2, ymm2, ymm0
	vsubpd	ymm2, ymm2, ymm0
	vpor	ymm3, ymm3, ymm0
	vsubpd	ymm3, ymm3, ymm0
	vpor	ymm4, ymm4, ymm0
	vsubpd	ymm4, ymm4, ymm0
	vmovupd	ymmword ptr [rcx + 8*rdi], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 32], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 64], ymm3
	vmovupd	ymmword ptr [rcx + 8*rdi + 96], ymm4
	vpmovzxdq	ymm1, xmmword ptr [rdx + 4*rdi + 64] # ymm1 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpmovzxdq	ymm2, xmmword ptr [rdx + 4*rdi + 80] # ymm2 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpmovzxdq	ymm3, xmmword ptr [rdx + 4*rdi + 96] # ymm3 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpmovzxdq	ymm4, xmmword ptr [rdx + 4*rdi + 112] # ymm4 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpor	ymm1, ymm1, ymm0
	vsubpd	ymm1, ymm1, ymm0
	vpor	ymm2, ymm2, ymm0
	vsubpd	ymm2, ymm2, ymm0
	vpor	ymm3, ymm3, ymm0
	vsubpd	ymm3, ymm3, ymm0
	vpor	ymm4, ymm4, ymm0
	vsubpd	ymm4, ymm4, ymm0
	vmovupd	ymmword ptr [rcx + 8*rdi + 128], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 160], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 192], ymm3
	vmovupd	ymmword ptr [rcx + 8*rdi + 224], ymm4
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_411
	jmp	.LBB0_757
.LBB0_415:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_761
# %bb.416:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vpbroadcastq	ymm0, qword ptr [rip + .LCPI0_6] # ymm0 = [4841369599423283200,4841369599423283200,4841369599423283200,4841369599423283200]
	vpxor	xmm1, xmm1, xmm1
	vpbroadcastq	ymm2, qword ptr [rip + .LCPI0_7] # ymm2 = [4985484787499139072,4985484787499139072,4985484787499139072,4985484787499139072]
	vbroadcastsd	ymm3, qword ptr [rip + .LCPI0_8] # ymm3 = [1.9342813118337666E+25,1.9342813118337666E+25,1.9342813118337666E+25,1.9342813118337666E+25]
.LBB0_417:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm4, ymmword ptr [rdx + 8*rdi]
	vmovdqu	ymm5, ymmword ptr [rdx + 8*rdi + 32]
	vmovdqu	ymm6, ymmword ptr [rdx + 8*rdi + 64]
	vmovdqu	ymm7, ymmword ptr [rdx + 8*rdi + 96]
	vpblendd	ymm8, ymm4, ymm1, 170           # ymm8 = ymm4[0],ymm1[1],ymm4[2],ymm1[3],ymm4[4],ymm1[5],ymm4[6],ymm1[7]
	vpor	ymm8, ymm8, ymm0
	vpsrlq	ymm4, ymm4, 32
	vpor	ymm4, ymm4, ymm2
	vsubpd	ymm4, ymm4, ymm3
	vaddpd	ymm4, ymm8, ymm4
	vpblendd	ymm8, ymm5, ymm1, 170           # ymm8 = ymm5[0],ymm1[1],ymm5[2],ymm1[3],ymm5[4],ymm1[5],ymm5[6],ymm1[7]
	vpor	ymm8, ymm8, ymm0
	vpsrlq	ymm5, ymm5, 32
	vpor	ymm5, ymm5, ymm2
	vsubpd	ymm5, ymm5, ymm3
	vaddpd	ymm5, ymm8, ymm5
	vpblendd	ymm8, ymm6, ymm1, 170           # ymm8 = ymm6[0],ymm1[1],ymm6[2],ymm1[3],ymm6[4],ymm1[5],ymm6[6],ymm1[7]
	vpor	ymm8, ymm8, ymm0
	vpsrlq	ymm6, ymm6, 32
	vpor	ymm6, ymm6, ymm2
	vsubpd	ymm6, ymm6, ymm3
	vaddpd	ymm6, ymm8, ymm6
	vpblendd	ymm8, ymm7, ymm1, 170           # ymm8 = ymm7[0],ymm1[1],ymm7[2],ymm1[3],ymm7[4],ymm1[5],ymm7[6],ymm1[7]
	vpor	ymm8, ymm8, ymm0
	vpsrlq	ymm7, ymm7, 32
	vpor	ymm7, ymm7, ymm2
	vsubpd	ymm7, ymm7, ymm3
	vaddpd	ymm7, ymm8, ymm7
	vmovupd	ymmword ptr [rcx + 8*rdi], ymm4
	vmovupd	ymmword ptr [rcx + 8*rdi + 32], ymm5
	vmovupd	ymmword ptr [rcx + 8*rdi + 64], ymm6
	vmovupd	ymmword ptr [rcx + 8*rdi + 96], ymm7
	vmovdqu	ymm4, ymmword ptr [rdx + 8*rdi + 128]
	vmovdqu	ymm5, ymmword ptr [rdx + 8*rdi + 160]
	vmovdqu	ymm6, ymmword ptr [rdx + 8*rdi + 192]
	vmovdqu	ymm7, ymmword ptr [rdx + 8*rdi + 224]
	vpblendd	ymm8, ymm4, ymm1, 170           # ymm8 = ymm4[0],ymm1[1],ymm4[2],ymm1[3],ymm4[4],ymm1[5],ymm4[6],ymm1[7]
	vpor	ymm8, ymm8, ymm0
	vpsrlq	ymm4, ymm4, 32
	vpor	ymm4, ymm4, ymm2
	vsubpd	ymm4, ymm4, ymm3
	vaddpd	ymm4, ymm8, ymm4
	vpblendd	ymm8, ymm5, ymm1, 170           # ymm8 = ymm5[0],ymm1[1],ymm5[2],ymm1[3],ymm5[4],ymm1[5],ymm5[6],ymm1[7]
	vpor	ymm8, ymm8, ymm0
	vpsrlq	ymm5, ymm5, 32
	vpor	ymm5, ymm5, ymm2
	vsubpd	ymm5, ymm5, ymm3
	vaddpd	ymm5, ymm8, ymm5
	vpblendd	ymm8, ymm6, ymm1, 170           # ymm8 = ymm6[0],ymm1[1],ymm6[2],ymm1[3],ymm6[4],ymm1[5],ymm6[6],ymm1[7]
	vpor	ymm8, ymm8, ymm0
	vpsrlq	ymm6, ymm6, 32
	vpor	ymm6, ymm6, ymm2
	vsubpd	ymm6, ymm6, ymm3
	vaddpd	ymm6, ymm8, ymm6
	vpblendd	ymm8, ymm7, ymm1, 170           # ymm8 = ymm7[0],ymm1[1],ymm7[2],ymm1[3],ymm7[4],ymm1[5],ymm7[6],ymm1[7]
	vpor	ymm8, ymm8, ymm0
	vpsrlq	ymm7, ymm7, 32
	vpor	ymm7, ymm7, ymm2
	vsubpd	ymm7, ymm7, ymm3
	vaddpd	ymm7, ymm8, ymm7
	vmovupd	ymmword ptr [rcx + 8*rdi + 128], ymm4
	vmovupd	ymmword ptr [rcx + 8*rdi + 160], ymm5
	vmovupd	ymmword ptr [rcx + 8*rdi + 192], ymm6
	vmovupd	ymmword ptr [rcx + 8*rdi + 224], ymm7
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_417
	jmp	.LBB0_762
.LBB0_418:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_767
# %bb.419:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_420:                              # =>This Inner Loop Header: Depth=1
	vpmovzxwd	xmm0, qword ptr [rdx + 2*rdi] # xmm0 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpmovzxwd	xmm1, qword ptr [rdx + 2*rdi + 8] # xmm1 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpmovzxwd	xmm2, qword ptr [rdx + 2*rdi + 16] # xmm2 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpmovzxwd	xmm3, qword ptr [rdx + 2*rdi + 24] # xmm3 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vcvtdq2pd	ymm0, xmm0
	vcvtdq2pd	ymm1, xmm1
	vcvtdq2pd	ymm2, xmm2
	vcvtdq2pd	ymm3, xmm3
	vmovups	ymmword ptr [rcx + 8*rdi], ymm0
	vmovups	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + 8*rdi + 96], ymm3
	vpmovzxwd	xmm0, qword ptr [rdx + 2*rdi + 32] # xmm0 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpmovzxwd	xmm1, qword ptr [rdx + 2*rdi + 40] # xmm1 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpmovzxwd	xmm2, qword ptr [rdx + 2*rdi + 48] # xmm2 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpmovzxwd	xmm3, qword ptr [rdx + 2*rdi + 56] # xmm3 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vcvtdq2pd	ymm0, xmm0
	vcvtdq2pd	ymm1, xmm1
	vcvtdq2pd	ymm2, xmm2
	vcvtdq2pd	ymm3, xmm3
	vmovupd	ymmword ptr [rcx + 8*rdi + 128], ymm0
	vmovupd	ymmword ptr [rcx + 8*rdi + 160], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 192], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 224], ymm3
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_420
	jmp	.LBB0_768
.LBB0_421:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_772
# %bb.422:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_423:                              # =>This Inner Loop Header: Depth=1
	vpmovsxwd	xmm0, qword ptr [rdx + 2*rdi]
	vpmovsxwd	xmm1, qword ptr [rdx + 2*rdi + 8]
	vpmovsxwd	xmm2, qword ptr [rdx + 2*rdi + 16]
	vpmovsxwd	xmm3, qword ptr [rdx + 2*rdi + 24]
	vcvtdq2pd	ymm0, xmm0
	vcvtdq2pd	ymm1, xmm1
	vcvtdq2pd	ymm2, xmm2
	vcvtdq2pd	ymm3, xmm3
	vmovups	ymmword ptr [rcx + 8*rdi], ymm0
	vmovups	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + 8*rdi + 96], ymm3
	vpmovsxwd	xmm0, qword ptr [rdx + 2*rdi + 32]
	vpmovsxwd	xmm1, qword ptr [rdx + 2*rdi + 40]
	vpmovsxwd	xmm2, qword ptr [rdx + 2*rdi + 48]
	vpmovsxwd	xmm3, qword ptr [rdx + 2*rdi + 56]
	vcvtdq2pd	ymm0, xmm0
	vcvtdq2pd	ymm1, xmm1
	vcvtdq2pd	ymm2, xmm2
	vcvtdq2pd	ymm3, xmm3
	vmovupd	ymmword ptr [rcx + 8*rdi + 128], ymm0
	vmovupd	ymmword ptr [rcx + 8*rdi + 160], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 192], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 224], ymm3
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_423
	jmp	.LBB0_773
.LBB0_424:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_777
# %bb.425:
	mov	r10, r8
	and	r10, -2
	neg	r10
	xor	edi, edi
.LBB0_426:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	xmm0, xmmword ptr [rdx + 8*rdi]
	vmovdqu	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	vpextrq	rax, xmm0, 1
	vcvtsi2sd	xmm2, xmm11, rax
	vmovdqu	xmm3, xmmword ptr [rdx + 8*rdi + 32]
	vmovq	rax, xmm0
	vcvtsi2sd	xmm0, xmm11, rax
	vpextrq	rax, xmm1, 1
	vcvtsi2sd	xmm4, xmm11, rax
	vmovdqu	xmm5, xmmword ptr [rdx + 8*rdi + 48]
	vmovq	rax, xmm1
	vcvtsi2sd	xmm1, xmm11, rax
	vpextrq	rax, xmm5, 1
	vcvtsi2sd	xmm6, xmm11, rax
	vunpcklpd	xmm8, xmm0, xmm2        # xmm8 = xmm0[0],xmm2[0]
	vmovq	rax, xmm5
	vcvtsi2sd	xmm2, xmm11, rax
	vpextrq	rax, xmm3, 1
	vcvtsi2sd	xmm5, xmm11, rax
	vunpcklpd	xmm10, xmm1, xmm4       # xmm10 = xmm1[0],xmm4[0]
	vmovq	rax, xmm3
	vcvtsi2sd	xmm3, xmm11, rax
	vunpcklpd	xmm9, xmm2, xmm6        # xmm9 = xmm2[0],xmm6[0]
	vmovdqu	xmm4, xmmword ptr [rdx + 8*rdi + 80]
	vpextrq	rax, xmm4, 1
	vunpcklpd	xmm3, xmm3, xmm5        # xmm3 = xmm3[0],xmm5[0]
	vcvtsi2sd	xmm5, xmm11, rax
	vmovq	rax, xmm4
	vcvtsi2sd	xmm4, xmm11, rax
	vunpcklpd	xmm4, xmm4, xmm5        # xmm4 = xmm4[0],xmm5[0]
	vmovdqu	xmm5, xmmword ptr [rdx + 8*rdi + 64]
	vpextrq	rax, xmm5, 1
	vcvtsi2sd	xmm6, xmm11, rax
	vmovq	rax, xmm5
	vcvtsi2sd	xmm5, xmm11, rax
	vmovdqu	xmm7, xmmword ptr [rdx + 8*rdi + 112]
	vpextrq	rax, xmm7, 1
	vcvtsi2sd	xmm0, xmm11, rax
	vmovq	rax, xmm7
	vcvtsi2sd	xmm7, xmm11, rax
	vmovdqu	xmm2, xmmword ptr [rdx + 8*rdi + 96]
	vpextrq	rax, xmm2, 1
	vcvtsi2sd	xmm1, xmm11, rax
	vunpcklpd	xmm5, xmm5, xmm6        # xmm5 = xmm5[0],xmm6[0]
	vmovq	rax, xmm2
	vcvtsi2sd	xmm2, xmm11, rax
	vunpcklpd	xmm0, xmm7, xmm0        # xmm0 = xmm7[0],xmm0[0]
	vunpcklpd	xmm1, xmm2, xmm1        # xmm1 = xmm2[0],xmm1[0]
	vmovupd	xmmword ptr [rcx + 8*rdi + 16], xmm10
	vmovupd	xmmword ptr [rcx + 8*rdi], xmm8
	vmovupd	xmmword ptr [rcx + 8*rdi + 32], xmm3
	vmovupd	xmmword ptr [rcx + 8*rdi + 48], xmm9
	vmovupd	xmmword ptr [rcx + 8*rdi + 64], xmm5
	vmovupd	xmmword ptr [rcx + 8*rdi + 80], xmm4
	vmovupd	xmmword ptr [rcx + 8*rdi + 96], xmm1
	vmovupd	xmmword ptr [rcx + 8*rdi + 112], xmm0
	vmovdqu	xmm0, xmmword ptr [rdx + 8*rdi + 128]
	vmovdqu	xmm1, xmmword ptr [rdx + 8*rdi + 144]
	vpextrq	rax, xmm0, 1
	vcvtsi2sd	xmm2, xmm11, rax
	vmovdqu	xmm3, xmmword ptr [rdx + 8*rdi + 160]
	vmovq	rax, xmm0
	vcvtsi2sd	xmm0, xmm11, rax
	vpextrq	rax, xmm1, 1
	vcvtsi2sd	xmm4, xmm11, rax
	vmovdqu	xmm5, xmmword ptr [rdx + 8*rdi + 176]
	vmovq	rax, xmm1
	vcvtsi2sd	xmm1, xmm11, rax
	vpextrq	rax, xmm5, 1
	vcvtsi2sd	xmm6, xmm11, rax
	vunpcklpd	xmm8, xmm0, xmm2        # xmm8 = xmm0[0],xmm2[0]
	vmovq	rax, xmm5
	vcvtsi2sd	xmm2, xmm11, rax
	vpextrq	rax, xmm3, 1
	vcvtsi2sd	xmm5, xmm11, rax
	vunpcklpd	xmm10, xmm1, xmm4       # xmm10 = xmm1[0],xmm4[0]
	vmovq	rax, xmm3
	vcvtsi2sd	xmm3, xmm11, rax
	vunpcklpd	xmm9, xmm2, xmm6        # xmm9 = xmm2[0],xmm6[0]
	vmovdqu	xmm4, xmmword ptr [rdx + 8*rdi + 208]
	vpextrq	rax, xmm4, 1
	vunpcklpd	xmm3, xmm3, xmm5        # xmm3 = xmm3[0],xmm5[0]
	vcvtsi2sd	xmm5, xmm11, rax
	vmovq	rax, xmm4
	vcvtsi2sd	xmm4, xmm11, rax
	vunpcklpd	xmm4, xmm4, xmm5        # xmm4 = xmm4[0],xmm5[0]
	vmovdqu	xmm5, xmmword ptr [rdx + 8*rdi + 192]
	vpextrq	rax, xmm5, 1
	vcvtsi2sd	xmm6, xmm11, rax
	vmovq	rax, xmm5
	vcvtsi2sd	xmm5, xmm11, rax
	vmovdqu	xmm7, xmmword ptr [rdx + 8*rdi + 240]
	vpextrq	rax, xmm7, 1
	vcvtsi2sd	xmm0, xmm11, rax
	vmovq	rax, xmm7
	vcvtsi2sd	xmm7, xmm11, rax
	vmovdqu	xmm2, xmmword ptr [rdx + 8*rdi + 224]
	vpextrq	rax, xmm2, 1
	vcvtsi2sd	xmm1, xmm11, rax
	vunpcklpd	xmm5, xmm5, xmm6        # xmm5 = xmm5[0],xmm6[0]
	vmovq	rax, xmm2
	vcvtsi2sd	xmm2, xmm11, rax
	vunpcklpd	xmm0, xmm7, xmm0        # xmm0 = xmm7[0],xmm0[0]
	vunpcklpd	xmm1, xmm2, xmm1        # xmm1 = xmm2[0],xmm1[0]
	vmovupd	xmmword ptr [rcx + 8*rdi + 144], xmm10
	vmovupd	xmmword ptr [rcx + 8*rdi + 128], xmm8
	vmovupd	xmmword ptr [rcx + 8*rdi + 160], xmm3
	vmovupd	xmmword ptr [rcx + 8*rdi + 176], xmm9
	vmovupd	xmmword ptr [rcx + 8*rdi + 192], xmm5
	vmovupd	xmmword ptr [rcx + 8*rdi + 208], xmm4
	vmovupd	xmmword ptr [rcx + 8*rdi + 224], xmm1
	vmovupd	xmmword ptr [rcx + 8*rdi + 240], xmm0
	add	rdi, 32
	add	r10, 2
	jne	.LBB0_426
	jmp	.LBB0_778
.LBB0_430:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_782
# %bb.431:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_432:                              # =>This Inner Loop Header: Depth=1
	vcvtdq2pd	ymm0, xmmword ptr [rdx + 4*rdi]
	vcvtdq2pd	ymm1, xmmword ptr [rdx + 4*rdi + 16]
	vcvtdq2pd	ymm2, xmmword ptr [rdx + 4*rdi + 32]
	vcvtdq2pd	ymm3, xmmword ptr [rdx + 4*rdi + 48]
	vmovups	ymmword ptr [rcx + 8*rdi], ymm0
	vmovups	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + 8*rdi + 96], ymm3
	vcvtdq2pd	ymm0, xmmword ptr [rdx + 4*rdi + 64]
	vcvtdq2pd	ymm1, xmmword ptr [rdx + 4*rdi + 80]
	vcvtdq2pd	ymm2, xmmword ptr [rdx + 4*rdi + 96]
	vcvtdq2pd	ymm3, xmmword ptr [rdx + 4*rdi + 112]
	vmovupd	ymmword ptr [rcx + 8*rdi + 128], ymm0
	vmovupd	ymmword ptr [rcx + 8*rdi + 160], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 192], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 224], ymm3
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_432
	jmp	.LBB0_783
.LBB0_439:
	mov	r14d, r9d
	and	r14d, -4
	lea	rax, [r14 - 4]
	mov	r10, rax
	shr	r10, 2
	add	r10, 1
	mov	r8d, r10d
	and	r8d, 3
	cmp	rax, 12
	jae	.LBB0_635
# %bb.440:
	xor	eax, eax
	jmp	.LBB0_637
.LBB0_441:
	mov	r14d, r9d
	and	r14d, -4
	lea	rax, [r14 - 4]
	mov	r10, rax
	shr	r10, 2
	add	r10, 1
	mov	r8d, r10d
	and	r8d, 3
	cmp	rax, 12
	jae	.LBB0_643
# %bb.442:
	xor	eax, eax
	jmp	.LBB0_645
.LBB0_514:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB0_879
# %bb.515:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vmovdqa	xmm0, xmmword ptr [rip + .LCPI0_12] # xmm0 = <0,4,8,12,u,u,u,u,u,u,u,u,u,u,u,u>
.LBB0_516:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	xmm1, xmmword ptr [rdx + 4*rdi]
	vmovdqu	xmm2, xmmword ptr [rdx + 4*rdi + 16]
	vmovdqu	xmm3, xmmword ptr [rdx + 4*rdi + 32]
	vmovdqu	xmm4, xmmword ptr [rdx + 4*rdi + 48]
	vpshufb	xmm2, xmm2, xmm0
	vpshufb	xmm1, xmm1, xmm0
	vpunpckldq	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0],xmm1[1],xmm2[1]
	vpshufb	xmm2, xmm4, xmm0
	vpshufb	xmm3, xmm3, xmm0
	vpunpckldq	xmm2, xmm3, xmm2        # xmm2 = xmm3[0],xmm2[0],xmm3[1],xmm2[1]
	vmovdqu	xmm3, xmmword ptr [rdx + 4*rdi + 80]
	vpshufb	xmm3, xmm3, xmm0
	vmovdqu	xmm4, xmmword ptr [rdx + 4*rdi + 64]
	vpshufb	xmm4, xmm4, xmm0
	vpunpckldq	xmm3, xmm4, xmm3        # xmm3 = xmm4[0],xmm3[0],xmm4[1],xmm3[1]
	vmovdqu	xmm4, xmmword ptr [rdx + 4*rdi + 112]
	vpshufb	xmm4, xmm4, xmm0
	vmovdqu	xmm5, xmmword ptr [rdx + 4*rdi + 96]
	vpshufb	xmm5, xmm5, xmm0
	vpunpckldq	xmm4, xmm5, xmm4        # xmm4 = xmm5[0],xmm4[0],xmm5[1],xmm4[1]
	vinserti128	ymm3, ymm3, xmm4, 1
	vinserti128	ymm1, ymm1, xmm2, 1
	vpunpcklqdq	ymm1, ymm1, ymm3        # ymm1 = ymm1[0],ymm3[0],ymm1[2],ymm3[2]
	vpermq	ymm1, ymm1, 216                 # ymm1 = ymm1[0,2,1,3]
	vmovdqu	ymmword ptr [rcx + rdi], ymm1
	vmovdqu	xmm1, xmmword ptr [rdx + 4*rdi + 128]
	vmovdqu	xmm2, xmmword ptr [rdx + 4*rdi + 144]
	vmovdqu	xmm3, xmmword ptr [rdx + 4*rdi + 160]
	vmovdqu	xmm4, xmmword ptr [rdx + 4*rdi + 176]
	vpshufb	xmm2, xmm2, xmm0
	vpshufb	xmm1, xmm1, xmm0
	vpunpckldq	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0],xmm1[1],xmm2[1]
	vpshufb	xmm2, xmm4, xmm0
	vpshufb	xmm3, xmm3, xmm0
	vpunpckldq	xmm2, xmm3, xmm2        # xmm2 = xmm3[0],xmm2[0],xmm3[1],xmm2[1]
	vmovdqu	xmm3, xmmword ptr [rdx + 4*rdi + 208]
	vpshufb	xmm3, xmm3, xmm0
	vmovdqu	xmm4, xmmword ptr [rdx + 4*rdi + 192]
	vpshufb	xmm4, xmm4, xmm0
	vpunpckldq	xmm3, xmm4, xmm3        # xmm3 = xmm4[0],xmm3[0],xmm4[1],xmm3[1]
	vmovdqu	xmm4, xmmword ptr [rdx + 4*rdi + 240]
	vpshufb	xmm4, xmm4, xmm0
	vmovdqu	xmm5, xmmword ptr [rdx + 4*rdi + 224]
	vpshufb	xmm5, xmm5, xmm0
	vpunpckldq	xmm4, xmm5, xmm4        # xmm4 = xmm5[0],xmm4[0],xmm5[1],xmm4[1]
	vinserti128	ymm3, ymm3, xmm4, 1
	vinserti128	ymm1, ymm1, xmm2, 1
	vpunpcklqdq	ymm1, ymm1, ymm3        # ymm1 = ymm1[0],ymm3[0],ymm1[2],ymm3[2]
	vpermq	ymm1, ymm1, 216                 # ymm1 = ymm1[0,2,1,3]
	vmovdqu	ymmword ptr [rcx + rdi + 32], ymm1
	add	rdi, 64
	add	rax, 2
	jne	.LBB0_516
	jmp	.LBB0_880
.LBB0_517:
	mov	esi, r9d
	and	esi, -128
	lea	rax, [rsi - 128]
	mov	r8, rax
	shr	r8, 7
	add	r8, 1
	test	rax, rax
	je	.LBB0_887
# %bb.518:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_519:                              # =>This Inner Loop Header: Depth=1
	vmovups	ymm0, ymmword ptr [rdx + rdi]
	vmovups	ymm1, ymmword ptr [rdx + rdi + 32]
	vmovups	ymm2, ymmword ptr [rdx + rdi + 64]
	vmovups	ymm3, ymmword ptr [rdx + rdi + 96]
	vmovups	ymmword ptr [rcx + rdi], ymm0
	vmovups	ymmword ptr [rcx + rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + rdi + 96], ymm3
	vmovupd	ymm0, ymmword ptr [rdx + rdi + 128]
	vmovupd	ymm1, ymmword ptr [rdx + rdi + 160]
	vmovupd	ymm2, ymmword ptr [rdx + rdi + 192]
	vmovupd	ymm3, ymmword ptr [rdx + rdi + 224]
	vmovupd	ymmword ptr [rcx + rdi + 128], ymm0
	vmovupd	ymmword ptr [rcx + rdi + 160], ymm1
	vmovupd	ymmword ptr [rcx + rdi + 192], ymm2
	vmovupd	ymmword ptr [rcx + rdi + 224], ymm3
	add	rdi, 256
	add	rax, 2
	jne	.LBB0_519
	jmp	.LBB0_888
.LBB0_520:
	mov	esi, r9d
	and	esi, -64
	lea	rax, [rsi - 64]
	mov	r8, rax
	shr	r8, 6
	add	r8, 1
	test	rax, rax
	je	.LBB0_706
# %bb.521:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_522:                              # =>This Inner Loop Header: Depth=1
	vpmovsxbw	ymm0, xmmword ptr [rdx + rdi]
	vpmovsxbw	ymm1, xmmword ptr [rdx + rdi + 16]
	vpmovsxbw	ymm2, xmmword ptr [rdx + rdi + 32]
	vpmovsxbw	ymm3, xmmword ptr [rdx + rdi + 48]
	vmovdqu	ymmword ptr [rcx + 2*rdi], ymm0
	vmovdqu	ymmword ptr [rcx + 2*rdi + 32], ymm1
	vmovdqu	ymmword ptr [rcx + 2*rdi + 64], ymm2
	vmovdqu	ymmword ptr [rcx + 2*rdi + 96], ymm3
	vpmovsxbw	ymm0, xmmword ptr [rdx + rdi + 64]
	vpmovsxbw	ymm1, xmmword ptr [rdx + rdi + 80]
	vpmovsxbw	ymm2, xmmword ptr [rdx + rdi + 96]
	vpmovsxbw	ymm3, xmmword ptr [rdx + rdi + 112]
	vmovdqu	ymmword ptr [rcx + 2*rdi + 128], ymm0
	vmovdqu	ymmword ptr [rcx + 2*rdi + 160], ymm1
	vmovdqu	ymmword ptr [rcx + 2*rdi + 192], ymm2
	vmovdqu	ymmword ptr [rcx + 2*rdi + 224], ymm3
	sub	rdi, -128
	add	rax, 2
	jne	.LBB0_522
	jmp	.LBB0_707
.LBB0_523:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_895
# %bb.524:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vmovdqa	xmm0, xmmword ptr [rip + .LCPI0_4] # xmm0 = <0,8,u,u,u,u,u,u,u,u,u,u,u,u,u,u>
.LBB0_525:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	xmm1, xmmword ptr [rdx + 8*rdi]
	vmovdqu	xmm2, xmmword ptr [rdx + 8*rdi + 16]
	vmovdqu	xmm3, xmmword ptr [rdx + 8*rdi + 32]
	vmovdqu	xmm4, xmmword ptr [rdx + 8*rdi + 48]
	vpshufb	xmm2, xmm2, xmm0
	vpshufb	xmm1, xmm1, xmm0
	vpunpcklwd	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0],xmm1[1],xmm2[1],xmm1[2],xmm2[2],xmm1[3],xmm2[3]
	vpshufb	xmm2, xmm4, xmm0
	vpshufb	xmm3, xmm3, xmm0
	vpunpcklwd	xmm2, xmm3, xmm2        # xmm2 = xmm3[0],xmm2[0],xmm3[1],xmm2[1],xmm3[2],xmm2[2],xmm3[3],xmm2[3]
	vpunpckldq	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0],xmm1[1],xmm2[1]
	vmovdqu	xmm2, xmmword ptr [rdx + 8*rdi + 80]
	vpshufb	xmm2, xmm2, xmm0
	vmovdqu	xmm3, xmmword ptr [rdx + 8*rdi + 64]
	vpshufb	xmm3, xmm3, xmm0
	vpunpcklwd	xmm2, xmm3, xmm2        # xmm2 = xmm3[0],xmm2[0],xmm3[1],xmm2[1],xmm3[2],xmm2[2],xmm3[3],xmm2[3]
	vmovdqu	xmm3, xmmword ptr [rdx + 8*rdi + 112]
	vpshufb	xmm3, xmm3, xmm0
	vmovdqu	xmm4, xmmword ptr [rdx + 8*rdi + 96]
	vpshufb	xmm4, xmm4, xmm0
	vpunpcklwd	xmm3, xmm4, xmm3        # xmm3 = xmm4[0],xmm3[0],xmm4[1],xmm3[1],xmm4[2],xmm3[2],xmm4[3],xmm3[3]
	vpunpckldq	xmm2, xmm2, xmm3        # xmm2 = xmm2[0],xmm3[0],xmm2[1],xmm3[1]
	vpunpcklqdq	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0]
	vmovdqu	xmmword ptr [rcx + rdi], xmm1
	vmovdqu	xmm1, xmmword ptr [rdx + 8*rdi + 128]
	vmovdqu	xmm2, xmmword ptr [rdx + 8*rdi + 144]
	vmovdqu	xmm3, xmmword ptr [rdx + 8*rdi + 160]
	vmovdqu	xmm4, xmmword ptr [rdx + 8*rdi + 176]
	vpshufb	xmm2, xmm2, xmm0
	vpshufb	xmm1, xmm1, xmm0
	vpunpcklwd	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0],xmm1[1],xmm2[1],xmm1[2],xmm2[2],xmm1[3],xmm2[3]
	vpshufb	xmm2, xmm4, xmm0
	vpshufb	xmm3, xmm3, xmm0
	vpunpcklwd	xmm2, xmm3, xmm2        # xmm2 = xmm3[0],xmm2[0],xmm3[1],xmm2[1],xmm3[2],xmm2[2],xmm3[3],xmm2[3]
	vpunpckldq	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0],xmm1[1],xmm2[1]
	vmovdqu	xmm2, xmmword ptr [rdx + 8*rdi + 208]
	vpshufb	xmm2, xmm2, xmm0
	vmovdqu	xmm3, xmmword ptr [rdx + 8*rdi + 192]
	vpshufb	xmm3, xmm3, xmm0
	vpunpcklwd	xmm2, xmm3, xmm2        # xmm2 = xmm3[0],xmm2[0],xmm3[1],xmm2[1],xmm3[2],xmm2[2],xmm3[3],xmm2[3]
	vmovdqu	xmm3, xmmword ptr [rdx + 8*rdi + 240]
	vpshufb	xmm3, xmm3, xmm0
	vmovdqu	xmm4, xmmword ptr [rdx + 8*rdi + 224]
	vpshufb	xmm4, xmm4, xmm0
	vpunpcklwd	xmm3, xmm4, xmm3        # xmm3 = xmm4[0],xmm3[0],xmm4[1],xmm3[1],xmm4[2],xmm3[2],xmm4[3],xmm3[3]
	vpunpckldq	xmm2, xmm2, xmm3        # xmm2 = xmm2[0],xmm3[0],xmm2[1],xmm3[1]
	vpunpcklqdq	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0]
	vmovdqu	xmmword ptr [rcx + rdi + 16], xmm1
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_525
	jmp	.LBB0_896
.LBB0_526:
	mov	esi, r9d
	and	esi, -64
	lea	rax, [rsi - 64]
	mov	r8, rax
	shr	r8, 6
	add	r8, 1
	test	rax, rax
	je	.LBB0_903
# %bb.527:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vmovdqa	ymm0, ymmword ptr [rip + .LCPI0_16] # ymm0 = [255,255,255,255,255,255,255,255,255,255,255,255,255,255,255,255]
.LBB0_528:                              # =>This Inner Loop Header: Depth=1
	vpand	ymm1, ymm0, ymmword ptr [rdx + 2*rdi]
	vextracti128	xmm2, ymm1, 1
	vpackuswb	xmm1, xmm1, xmm2
	vpand	ymm2, ymm0, ymmword ptr [rdx + 2*rdi + 32]
	vextracti128	xmm3, ymm2, 1
	vpackuswb	xmm2, xmm2, xmm3
	vpand	ymm3, ymm0, ymmword ptr [rdx + 2*rdi + 64]
	vextracti128	xmm4, ymm3, 1
	vpackuswb	xmm3, xmm3, xmm4
	vpand	ymm4, ymm0, ymmword ptr [rdx + 2*rdi + 96]
	vextracti128	xmm5, ymm4, 1
	vpackuswb	xmm4, xmm4, xmm5
	vmovdqu	xmmword ptr [rcx + rdi], xmm1
	vmovdqu	xmmword ptr [rcx + rdi + 16], xmm2
	vmovdqu	xmmword ptr [rcx + rdi + 32], xmm3
	vmovdqu	xmmword ptr [rcx + rdi + 48], xmm4
	vpand	ymm1, ymm0, ymmword ptr [rdx + 2*rdi + 128]
	vextracti128	xmm2, ymm1, 1
	vpackuswb	xmm1, xmm1, xmm2
	vpand	ymm2, ymm0, ymmword ptr [rdx + 2*rdi + 160]
	vextracti128	xmm3, ymm2, 1
	vpackuswb	xmm2, xmm2, xmm3
	vpand	ymm3, ymm0, ymmword ptr [rdx + 2*rdi + 192]
	vextracti128	xmm4, ymm3, 1
	vpackuswb	xmm3, xmm3, xmm4
	vpand	ymm4, ymm0, ymmword ptr [rdx + 2*rdi + 224]
	vextracti128	xmm5, ymm4, 1
	vpackuswb	xmm4, xmm4, xmm5
	vmovdqu	xmmword ptr [rcx + rdi + 64], xmm1
	vmovdqu	xmmword ptr [rcx + rdi + 80], xmm2
	vmovdqu	xmmword ptr [rcx + rdi + 96], xmm3
	vmovdqu	xmmword ptr [rcx + rdi + 112], xmm4
	sub	rdi, -128
	add	rax, 2
	jne	.LBB0_528
	jmp	.LBB0_904
.LBB0_529:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	rdi, rax
	shr	rdi, 5
	add	rdi, 1
	mov	r8d, edi
	and	r8d, 3
	cmp	rax, 96
	jae	.LBB0_676
# %bb.530:
	xor	eax, eax
	jmp	.LBB0_678
.LBB0_531:
	mov	esi, r9d
	and	esi, -64
	lea	rax, [rsi - 64]
	mov	r8, rax
	shr	r8, 6
	add	r8, 1
	test	rax, rax
	je	.LBB0_911
# %bb.532:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vmovdqa	ymm0, ymmword ptr [rip + .LCPI0_16] # ymm0 = [255,255,255,255,255,255,255,255,255,255,255,255,255,255,255,255]
.LBB0_533:                              # =>This Inner Loop Header: Depth=1
	vpand	ymm1, ymm0, ymmword ptr [rdx + 2*rdi]
	vextracti128	xmm2, ymm1, 1
	vpackuswb	xmm1, xmm1, xmm2
	vpand	ymm2, ymm0, ymmword ptr [rdx + 2*rdi + 32]
	vextracti128	xmm3, ymm2, 1
	vpackuswb	xmm2, xmm2, xmm3
	vpand	ymm3, ymm0, ymmword ptr [rdx + 2*rdi + 64]
	vextracti128	xmm4, ymm3, 1
	vpackuswb	xmm3, xmm3, xmm4
	vpand	ymm4, ymm0, ymmword ptr [rdx + 2*rdi + 96]
	vextracti128	xmm5, ymm4, 1
	vpackuswb	xmm4, xmm4, xmm5
	vmovdqu	xmmword ptr [rcx + rdi], xmm1
	vmovdqu	xmmword ptr [rcx + rdi + 16], xmm2
	vmovdqu	xmmword ptr [rcx + rdi + 32], xmm3
	vmovdqu	xmmword ptr [rcx + rdi + 48], xmm4
	vpand	ymm1, ymm0, ymmword ptr [rdx + 2*rdi + 128]
	vextracti128	xmm2, ymm1, 1
	vpackuswb	xmm1, xmm1, xmm2
	vpand	ymm2, ymm0, ymmword ptr [rdx + 2*rdi + 160]
	vextracti128	xmm3, ymm2, 1
	vpackuswb	xmm2, xmm2, xmm3
	vpand	ymm3, ymm0, ymmword ptr [rdx + 2*rdi + 192]
	vextracti128	xmm4, ymm3, 1
	vpackuswb	xmm3, xmm3, xmm4
	vpand	ymm4, ymm0, ymmword ptr [rdx + 2*rdi + 224]
	vextracti128	xmm5, ymm4, 1
	vpackuswb	xmm4, xmm4, xmm5
	vmovdqu	xmmword ptr [rcx + rdi + 64], xmm1
	vmovdqu	xmmword ptr [rcx + rdi + 80], xmm2
	vmovdqu	xmmword ptr [rcx + rdi + 96], xmm3
	vmovdqu	xmmword ptr [rcx + rdi + 112], xmm4
	sub	rdi, -128
	add	rax, 2
	jne	.LBB0_533
	jmp	.LBB0_912
.LBB0_534:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	rdi, rax
	shr	rdi, 5
	add	rdi, 1
	mov	r8d, edi
	and	r8d, 3
	cmp	rax, 96
	jae	.LBB0_686
# %bb.535:
	xor	eax, eax
	jmp	.LBB0_688
.LBB0_536:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_919
# %bb.537:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vmovdqa	xmm0, xmmword ptr [rip + .LCPI0_4] # xmm0 = <0,8,u,u,u,u,u,u,u,u,u,u,u,u,u,u>
.LBB0_538:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	xmm1, xmmword ptr [rdx + 8*rdi]
	vmovdqu	xmm2, xmmword ptr [rdx + 8*rdi + 16]
	vmovdqu	xmm3, xmmword ptr [rdx + 8*rdi + 32]
	vmovdqu	xmm4, xmmword ptr [rdx + 8*rdi + 48]
	vpshufb	xmm2, xmm2, xmm0
	vpshufb	xmm1, xmm1, xmm0
	vpunpcklwd	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0],xmm1[1],xmm2[1],xmm1[2],xmm2[2],xmm1[3],xmm2[3]
	vpshufb	xmm2, xmm4, xmm0
	vpshufb	xmm3, xmm3, xmm0
	vpunpcklwd	xmm2, xmm3, xmm2        # xmm2 = xmm3[0],xmm2[0],xmm3[1],xmm2[1],xmm3[2],xmm2[2],xmm3[3],xmm2[3]
	vpunpckldq	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0],xmm1[1],xmm2[1]
	vmovdqu	xmm2, xmmword ptr [rdx + 8*rdi + 80]
	vpshufb	xmm2, xmm2, xmm0
	vmovdqu	xmm3, xmmword ptr [rdx + 8*rdi + 64]
	vpshufb	xmm3, xmm3, xmm0
	vpunpcklwd	xmm2, xmm3, xmm2        # xmm2 = xmm3[0],xmm2[0],xmm3[1],xmm2[1],xmm3[2],xmm2[2],xmm3[3],xmm2[3]
	vmovdqu	xmm3, xmmword ptr [rdx + 8*rdi + 112]
	vpshufb	xmm3, xmm3, xmm0
	vmovdqu	xmm4, xmmword ptr [rdx + 8*rdi + 96]
	vpshufb	xmm4, xmm4, xmm0
	vpunpcklwd	xmm3, xmm4, xmm3        # xmm3 = xmm4[0],xmm3[0],xmm4[1],xmm3[1],xmm4[2],xmm3[2],xmm4[3],xmm3[3]
	vpunpckldq	xmm2, xmm2, xmm3        # xmm2 = xmm2[0],xmm3[0],xmm2[1],xmm3[1]
	vpunpcklqdq	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0]
	vmovdqu	xmmword ptr [rcx + rdi], xmm1
	vmovdqu	xmm1, xmmword ptr [rdx + 8*rdi + 128]
	vmovdqu	xmm2, xmmword ptr [rdx + 8*rdi + 144]
	vmovdqu	xmm3, xmmword ptr [rdx + 8*rdi + 160]
	vmovdqu	xmm4, xmmword ptr [rdx + 8*rdi + 176]
	vpshufb	xmm2, xmm2, xmm0
	vpshufb	xmm1, xmm1, xmm0
	vpunpcklwd	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0],xmm1[1],xmm2[1],xmm1[2],xmm2[2],xmm1[3],xmm2[3]
	vpshufb	xmm2, xmm4, xmm0
	vpshufb	xmm3, xmm3, xmm0
	vpunpcklwd	xmm2, xmm3, xmm2        # xmm2 = xmm3[0],xmm2[0],xmm3[1],xmm2[1],xmm3[2],xmm2[2],xmm3[3],xmm2[3]
	vpunpckldq	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0],xmm1[1],xmm2[1]
	vmovdqu	xmm2, xmmword ptr [rdx + 8*rdi + 208]
	vpshufb	xmm2, xmm2, xmm0
	vmovdqu	xmm3, xmmword ptr [rdx + 8*rdi + 192]
	vpshufb	xmm3, xmm3, xmm0
	vpunpcklwd	xmm2, xmm3, xmm2        # xmm2 = xmm3[0],xmm2[0],xmm3[1],xmm2[1],xmm3[2],xmm2[2],xmm3[3],xmm2[3]
	vmovdqu	xmm3, xmmword ptr [rdx + 8*rdi + 240]
	vpshufb	xmm3, xmm3, xmm0
	vmovdqu	xmm4, xmmword ptr [rdx + 8*rdi + 224]
	vpshufb	xmm4, xmm4, xmm0
	vpunpcklwd	xmm3, xmm4, xmm3        # xmm3 = xmm4[0],xmm3[0],xmm4[1],xmm3[1],xmm4[2],xmm3[2],xmm4[3],xmm3[3]
	vpunpckldq	xmm2, xmm2, xmm3        # xmm2 = xmm2[0],xmm3[0],xmm2[1],xmm3[1]
	vpunpcklqdq	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0]
	vmovdqu	xmmword ptr [rcx + rdi + 16], xmm1
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_538
	jmp	.LBB0_920
.LBB0_539:
	mov	esi, r9d
	and	esi, -128
	lea	rax, [rsi - 128]
	mov	r8, rax
	shr	r8, 7
	add	r8, 1
	test	rax, rax
	je	.LBB0_927
# %bb.540:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_541:                              # =>This Inner Loop Header: Depth=1
	vmovups	ymm0, ymmword ptr [rdx + rdi]
	vmovups	ymm1, ymmword ptr [rdx + rdi + 32]
	vmovups	ymm2, ymmword ptr [rdx + rdi + 64]
	vmovups	ymm3, ymmword ptr [rdx + rdi + 96]
	vmovups	ymmword ptr [rcx + rdi], ymm0
	vmovups	ymmword ptr [rcx + rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + rdi + 96], ymm3
	vmovupd	ymm0, ymmword ptr [rdx + rdi + 128]
	vmovupd	ymm1, ymmword ptr [rdx + rdi + 160]
	vmovupd	ymm2, ymmword ptr [rdx + rdi + 192]
	vmovupd	ymm3, ymmword ptr [rdx + rdi + 224]
	vmovupd	ymmword ptr [rcx + rdi + 128], ymm0
	vmovupd	ymmword ptr [rcx + rdi + 160], ymm1
	vmovupd	ymmword ptr [rcx + rdi + 192], ymm2
	vmovupd	ymmword ptr [rcx + rdi + 224], ymm3
	add	rdi, 256
	add	rax, 2
	jne	.LBB0_541
	jmp	.LBB0_928
.LBB0_542:
	mov	esi, r9d
	and	esi, -64
	lea	rax, [rsi - 64]
	mov	r8, rax
	shr	r8, 6
	add	r8, 1
	test	rax, rax
	je	.LBB0_714
# %bb.543:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_544:                              # =>This Inner Loop Header: Depth=1
	vpmovzxbw	ymm0, xmmword ptr [rdx + rdi] # ymm0 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero,mem[8],zero,mem[9],zero,mem[10],zero,mem[11],zero,mem[12],zero,mem[13],zero,mem[14],zero,mem[15],zero
	vpmovzxbw	ymm1, xmmword ptr [rdx + rdi + 16] # ymm1 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero,mem[8],zero,mem[9],zero,mem[10],zero,mem[11],zero,mem[12],zero,mem[13],zero,mem[14],zero,mem[15],zero
	vpmovzxbw	ymm2, xmmword ptr [rdx + rdi + 32] # ymm2 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero,mem[8],zero,mem[9],zero,mem[10],zero,mem[11],zero,mem[12],zero,mem[13],zero,mem[14],zero,mem[15],zero
	vpmovzxbw	ymm3, xmmword ptr [rdx + rdi + 48] # ymm3 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero,mem[8],zero,mem[9],zero,mem[10],zero,mem[11],zero,mem[12],zero,mem[13],zero,mem[14],zero,mem[15],zero
	vmovdqu	ymmword ptr [rcx + 2*rdi], ymm0
	vmovdqu	ymmword ptr [rcx + 2*rdi + 32], ymm1
	vmovdqu	ymmword ptr [rcx + 2*rdi + 64], ymm2
	vmovdqu	ymmword ptr [rcx + 2*rdi + 96], ymm3
	vpmovzxbw	ymm0, xmmword ptr [rdx + rdi + 64] # ymm0 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero,mem[8],zero,mem[9],zero,mem[10],zero,mem[11],zero,mem[12],zero,mem[13],zero,mem[14],zero,mem[15],zero
	vpmovzxbw	ymm1, xmmword ptr [rdx + rdi + 80] # ymm1 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero,mem[8],zero,mem[9],zero,mem[10],zero,mem[11],zero,mem[12],zero,mem[13],zero,mem[14],zero,mem[15],zero
	vpmovzxbw	ymm2, xmmword ptr [rdx + rdi + 96] # ymm2 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero,mem[8],zero,mem[9],zero,mem[10],zero,mem[11],zero,mem[12],zero,mem[13],zero,mem[14],zero,mem[15],zero
	vpmovzxbw	ymm3, xmmword ptr [rdx + rdi + 112] # ymm3 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero,mem[8],zero,mem[9],zero,mem[10],zero,mem[11],zero,mem[12],zero,mem[13],zero,mem[14],zero,mem[15],zero
	vmovdqu	ymmword ptr [rcx + 2*rdi + 128], ymm0
	vmovdqu	ymmword ptr [rcx + 2*rdi + 160], ymm1
	vmovdqu	ymmword ptr [rcx + 2*rdi + 192], ymm2
	vmovdqu	ymmword ptr [rcx + 2*rdi + 224], ymm3
	sub	rdi, -128
	add	rax, 2
	jne	.LBB0_544
	jmp	.LBB0_715
.LBB0_545:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB0_935
# %bb.546:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	vmovdqa	xmm0, xmmword ptr [rip + .LCPI0_12] # xmm0 = <0,4,8,12,u,u,u,u,u,u,u,u,u,u,u,u>
.LBB0_547:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	xmm1, xmmword ptr [rdx + 4*rdi]
	vmovdqu	xmm2, xmmword ptr [rdx + 4*rdi + 16]
	vmovdqu	xmm3, xmmword ptr [rdx + 4*rdi + 32]
	vmovdqu	xmm4, xmmword ptr [rdx + 4*rdi + 48]
	vpshufb	xmm2, xmm2, xmm0
	vpshufb	xmm1, xmm1, xmm0
	vpunpckldq	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0],xmm1[1],xmm2[1]
	vpshufb	xmm2, xmm4, xmm0
	vpshufb	xmm3, xmm3, xmm0
	vpunpckldq	xmm2, xmm3, xmm2        # xmm2 = xmm3[0],xmm2[0],xmm3[1],xmm2[1]
	vmovdqu	xmm3, xmmword ptr [rdx + 4*rdi + 80]
	vpshufb	xmm3, xmm3, xmm0
	vmovdqu	xmm4, xmmword ptr [rdx + 4*rdi + 64]
	vpshufb	xmm4, xmm4, xmm0
	vpunpckldq	xmm3, xmm4, xmm3        # xmm3 = xmm4[0],xmm3[0],xmm4[1],xmm3[1]
	vmovdqu	xmm4, xmmword ptr [rdx + 4*rdi + 112]
	vpshufb	xmm4, xmm4, xmm0
	vmovdqu	xmm5, xmmword ptr [rdx + 4*rdi + 96]
	vpshufb	xmm5, xmm5, xmm0
	vpunpckldq	xmm4, xmm5, xmm4        # xmm4 = xmm5[0],xmm4[0],xmm5[1],xmm4[1]
	vinserti128	ymm3, ymm3, xmm4, 1
	vinserti128	ymm1, ymm1, xmm2, 1
	vpunpcklqdq	ymm1, ymm1, ymm3        # ymm1 = ymm1[0],ymm3[0],ymm1[2],ymm3[2]
	vpermq	ymm1, ymm1, 216                 # ymm1 = ymm1[0,2,1,3]
	vmovdqu	ymmword ptr [rcx + rdi], ymm1
	vmovdqu	xmm1, xmmword ptr [rdx + 4*rdi + 128]
	vmovdqu	xmm2, xmmword ptr [rdx + 4*rdi + 144]
	vmovdqu	xmm3, xmmword ptr [rdx + 4*rdi + 160]
	vmovdqu	xmm4, xmmword ptr [rdx + 4*rdi + 176]
	vpshufb	xmm2, xmm2, xmm0
	vpshufb	xmm1, xmm1, xmm0
	vpunpckldq	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0],xmm1[1],xmm2[1]
	vpshufb	xmm2, xmm4, xmm0
	vpshufb	xmm3, xmm3, xmm0
	vpunpckldq	xmm2, xmm3, xmm2        # xmm2 = xmm3[0],xmm2[0],xmm3[1],xmm2[1]
	vmovdqu	xmm3, xmmword ptr [rdx + 4*rdi + 208]
	vpshufb	xmm3, xmm3, xmm0
	vmovdqu	xmm4, xmmword ptr [rdx + 4*rdi + 192]
	vpshufb	xmm4, xmm4, xmm0
	vpunpckldq	xmm3, xmm4, xmm3        # xmm3 = xmm4[0],xmm3[0],xmm4[1],xmm3[1]
	vmovdqu	xmm4, xmmword ptr [rdx + 4*rdi + 240]
	vpshufb	xmm4, xmm4, xmm0
	vmovdqu	xmm5, xmmword ptr [rdx + 4*rdi + 224]
	vpshufb	xmm5, xmm5, xmm0
	vpunpckldq	xmm4, xmm5, xmm4        # xmm4 = xmm5[0],xmm4[0],xmm5[1],xmm4[1]
	vinserti128	ymm3, ymm3, xmm4, 1
	vinserti128	ymm1, ymm1, xmm2, 1
	vpunpcklqdq	ymm1, ymm1, ymm3        # ymm1 = ymm1[0],ymm3[0],ymm1[2],ymm3[2]
	vpermq	ymm1, ymm1, 216                 # ymm1 = ymm1[0,2,1,3]
	vmovdqu	ymmword ptr [rcx + rdi + 32], ymm1
	add	rdi, 64
	add	rax, 2
	jne	.LBB0_547
	jmp	.LBB0_936
.LBB0_548:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_722
# %bb.549:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_550:                              # =>This Inner Loop Header: Depth=1
	vpmovsxbq	ymm0, dword ptr [rdx + rdi]
	vpmovsxbq	ymm1, dword ptr [rdx + rdi + 4]
	vpmovsxbq	ymm2, dword ptr [rdx + rdi + 8]
	vpmovsxbq	ymm3, dword ptr [rdx + rdi + 12]
	vmovdqu	ymmword ptr [rcx + 8*rdi], ymm0
	vmovdqu	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovdqu	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovdqu	ymmword ptr [rcx + 8*rdi + 96], ymm3
	vpmovsxbq	ymm0, dword ptr [rdx + rdi + 16]
	vpmovsxbq	ymm1, dword ptr [rdx + rdi + 20]
	vpmovsxbq	ymm2, dword ptr [rdx + rdi + 24]
	vpmovsxbq	ymm3, dword ptr [rdx + rdi + 28]
	vmovdqu	ymmword ptr [rcx + 8*rdi + 128], ymm0
	vmovdqu	ymmword ptr [rcx + 8*rdi + 160], ymm1
	vmovdqu	ymmword ptr [rcx + 8*rdi + 192], ymm2
	vmovdqu	ymmword ptr [rcx + 8*rdi + 224], ymm3
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_550
	jmp	.LBB0_723
.LBB0_551:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_730
# %bb.552:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_553:                              # =>This Inner Loop Header: Depth=1
	vmovups	ymm0, ymmword ptr [rdx + 8*rdi]
	vmovups	ymm1, ymmword ptr [rdx + 8*rdi + 32]
	vmovups	ymm2, ymmword ptr [rdx + 8*rdi + 64]
	vmovups	ymm3, ymmword ptr [rdx + 8*rdi + 96]
	vmovups	ymmword ptr [rcx + 8*rdi], ymm0
	vmovups	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + 8*rdi + 96], ymm3
	vmovupd	ymm0, ymmword ptr [rdx + 8*rdi + 128]
	vmovupd	ymm1, ymmword ptr [rdx + 8*rdi + 160]
	vmovupd	ymm2, ymmword ptr [rdx + 8*rdi + 192]
	vmovupd	ymm3, ymmword ptr [rdx + 8*rdi + 224]
	vmovupd	ymmword ptr [rcx + 8*rdi + 128], ymm0
	vmovupd	ymmword ptr [rcx + 8*rdi + 160], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 192], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 224], ymm3
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_553
	jmp	.LBB0_731
.LBB0_554:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_943
# %bb.555:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_556:                              # =>This Inner Loop Header: Depth=1
	vmovups	ymm0, ymmword ptr [rdx + 8*rdi]
	vmovups	ymm1, ymmword ptr [rdx + 8*rdi + 32]
	vmovups	ymm2, ymmword ptr [rdx + 8*rdi + 64]
	vmovups	ymm3, ymmword ptr [rdx + 8*rdi + 96]
	vmovups	ymmword ptr [rcx + 8*rdi], ymm0
	vmovups	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + 8*rdi + 96], ymm3
	vmovupd	ymm0, ymmword ptr [rdx + 8*rdi + 128]
	vmovupd	ymm1, ymmword ptr [rdx + 8*rdi + 160]
	vmovupd	ymm2, ymmword ptr [rdx + 8*rdi + 192]
	vmovupd	ymm3, ymmword ptr [rdx + 8*rdi + 224]
	vmovupd	ymmword ptr [rcx + 8*rdi + 128], ymm0
	vmovupd	ymmword ptr [rcx + 8*rdi + 160], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 192], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 224], ymm3
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_556
	jmp	.LBB0_944
.LBB0_557:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_738
# %bb.558:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_559:                              # =>This Inner Loop Header: Depth=1
	vpmovzxbq	ymm0, dword ptr [rdx + rdi] # ymm0 = mem[0],zero,zero,zero,zero,zero,zero,zero,mem[1],zero,zero,zero,zero,zero,zero,zero,mem[2],zero,zero,zero,zero,zero,zero,zero,mem[3],zero,zero,zero,zero,zero,zero,zero
	vpmovzxbq	ymm1, dword ptr [rdx + rdi + 4] # ymm1 = mem[0],zero,zero,zero,zero,zero,zero,zero,mem[1],zero,zero,zero,zero,zero,zero,zero,mem[2],zero,zero,zero,zero,zero,zero,zero,mem[3],zero,zero,zero,zero,zero,zero,zero
	vpmovzxbq	ymm2, dword ptr [rdx + rdi + 8] # ymm2 = mem[0],zero,zero,zero,zero,zero,zero,zero,mem[1],zero,zero,zero,zero,zero,zero,zero,mem[2],zero,zero,zero,zero,zero,zero,zero,mem[3],zero,zero,zero,zero,zero,zero,zero
	vpmovzxbq	ymm3, dword ptr [rdx + rdi + 12] # ymm3 = mem[0],zero,zero,zero,zero,zero,zero,zero,mem[1],zero,zero,zero,zero,zero,zero,zero,mem[2],zero,zero,zero,zero,zero,zero,zero,mem[3],zero,zero,zero,zero,zero,zero,zero
	vmovdqu	ymmword ptr [rcx + 8*rdi], ymm0
	vmovdqu	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovdqu	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovdqu	ymmword ptr [rcx + 8*rdi + 96], ymm3
	vpmovzxbq	ymm0, dword ptr [rdx + rdi + 16] # ymm0 = mem[0],zero,zero,zero,zero,zero,zero,zero,mem[1],zero,zero,zero,zero,zero,zero,zero,mem[2],zero,zero,zero,zero,zero,zero,zero,mem[3],zero,zero,zero,zero,zero,zero,zero
	vpmovzxbq	ymm1, dword ptr [rdx + rdi + 20] # ymm1 = mem[0],zero,zero,zero,zero,zero,zero,zero,mem[1],zero,zero,zero,zero,zero,zero,zero,mem[2],zero,zero,zero,zero,zero,zero,zero,mem[3],zero,zero,zero,zero,zero,zero,zero
	vpmovzxbq	ymm2, dword ptr [rdx + rdi + 24] # ymm2 = mem[0],zero,zero,zero,zero,zero,zero,zero,mem[1],zero,zero,zero,zero,zero,zero,zero,mem[2],zero,zero,zero,zero,zero,zero,zero,mem[3],zero,zero,zero,zero,zero,zero,zero
	vpmovzxbq	ymm3, dword ptr [rdx + rdi + 28] # ymm3 = mem[0],zero,zero,zero,zero,zero,zero,zero,mem[1],zero,zero,zero,zero,zero,zero,zero,mem[2],zero,zero,zero,zero,zero,zero,zero,mem[3],zero,zero,zero,zero,zero,zero,zero
	vmovdqu	ymmword ptr [rcx + 8*rdi + 128], ymm0
	vmovdqu	ymmword ptr [rcx + 8*rdi + 160], ymm1
	vmovdqu	ymmword ptr [rcx + 8*rdi + 192], ymm2
	vmovdqu	ymmword ptr [rcx + 8*rdi + 224], ymm3
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_559
	jmp	.LBB0_739
.LBB0_443:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_787
# %bb.444:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_445:                              # =>This Inner Loop Header: Depth=1
	vcvttpd2dq	xmm0, ymmword ptr [rdx + 8*rdi]
	vcvttpd2dq	xmm1, ymmword ptr [rdx + 8*rdi + 32]
	vcvttpd2dq	xmm2, ymmword ptr [rdx + 8*rdi + 64]
	vcvttpd2dq	xmm3, ymmword ptr [rdx + 8*rdi + 96]
	vinsertf128	ymm2, ymm2, xmm3, 1
	vpackusdw	ymm2, ymm2, ymm0
	vinsertf128	ymm0, ymm0, xmm1, 1
	vpackusdw	ymm0, ymm0, ymm0
	vpunpcklqdq	ymm0, ymm0, ymm2        # ymm0 = ymm0[0],ymm2[0],ymm0[2],ymm2[2]
	vpermq	ymm0, ymm0, 216                 # ymm0 = ymm0[0,2,1,3]
	vmovdqu	ymmword ptr [rcx + 2*rdi], ymm0
	vcvttpd2dq	xmm0, ymmword ptr [rdx + 8*rdi + 128]
	vcvttpd2dq	xmm1, ymmword ptr [rdx + 8*rdi + 160]
	vcvttpd2dq	xmm2, ymmword ptr [rdx + 8*rdi + 192]
	vcvttpd2dq	xmm3, ymmword ptr [rdx + 8*rdi + 224]
	vinsertf128	ymm2, ymm2, xmm3, 1
	vpackusdw	ymm2, ymm2, ymm0
	vinsertf128	ymm0, ymm0, xmm1, 1
	vpackusdw	ymm0, ymm0, ymm0
	vpunpcklqdq	ymm0, ymm0, ymm2        # ymm0 = ymm0[0],ymm2[0],ymm0[2],ymm2[2]
	vpermq	ymm0, ymm0, 216                 # ymm0 = ymm0[0,2,1,3]
	vmovdqu	ymmword ptr [rcx + 2*rdi + 32], ymm0
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_445
	jmp	.LBB0_788
.LBB0_446:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_792
# %bb.447:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_448:                              # =>This Inner Loop Header: Depth=1
	vcvttpd2dq	xmm0, ymmword ptr [rdx + 8*rdi]
	vcvttpd2dq	xmm1, ymmword ptr [rdx + 8*rdi + 32]
	vcvttpd2dq	xmm2, ymmword ptr [rdx + 8*rdi + 64]
	vcvttpd2dq	xmm3, ymmword ptr [rdx + 8*rdi + 96]
	vinsertf128	ymm2, ymm2, xmm3, 1
	vpackssdw	ymm2, ymm2, ymm0
	vinsertf128	ymm0, ymm0, xmm1, 1
	vpackssdw	ymm0, ymm0, ymm0
	vpunpcklqdq	ymm0, ymm0, ymm2        # ymm0 = ymm0[0],ymm2[0],ymm0[2],ymm2[2]
	vpermq	ymm0, ymm0, 216                 # ymm0 = ymm0[0,2,1,3]
	vmovdqu	ymmword ptr [rcx + 2*rdi], ymm0
	vcvttpd2dq	xmm0, ymmword ptr [rdx + 8*rdi + 128]
	vcvttpd2dq	xmm1, ymmword ptr [rdx + 8*rdi + 160]
	vcvttpd2dq	xmm2, ymmword ptr [rdx + 8*rdi + 192]
	vcvttpd2dq	xmm3, ymmword ptr [rdx + 8*rdi + 224]
	vinsertf128	ymm2, ymm2, xmm3, 1
	vpackssdw	ymm2, ymm2, ymm0
	vinsertf128	ymm0, ymm0, xmm1, 1
	vpackssdw	ymm0, ymm0, ymm0
	vpunpcklqdq	ymm0, ymm0, ymm2        # ymm0 = ymm0[0],ymm2[0],ymm0[2],ymm2[2]
	vpermq	ymm0, ymm0, 216                 # ymm0 = ymm0[0,2,1,3]
	vmovdqu	ymmword ptr [rcx + 2*rdi + 32], ymm0
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_448
	jmp	.LBB0_793
.LBB0_449:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB0_797
# %bb.450:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_451:                              # =>This Inner Loop Header: Depth=1
	vcvttps2dq	ymm0, ymmword ptr [rdx + 4*rdi]
	vextracti128	xmm1, ymm0, 1
	vpackusdw	xmm0, xmm0, xmm1
	vcvttps2dq	ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vextracti128	xmm2, ymm1, 1
	vpackusdw	xmm1, xmm1, xmm2
	vcvttps2dq	ymm2, ymmword ptr [rdx + 4*rdi + 64]
	vextracti128	xmm3, ymm2, 1
	vpackusdw	xmm2, xmm2, xmm3
	vcvttps2dq	ymm3, ymmword ptr [rdx + 4*rdi + 96]
	vextracti128	xmm4, ymm3, 1
	vpackusdw	xmm3, xmm3, xmm4
	vmovdqu	xmmword ptr [rcx + 2*rdi], xmm0
	vmovdqu	xmmword ptr [rcx + 2*rdi + 16], xmm1
	vmovdqu	xmmword ptr [rcx + 2*rdi + 32], xmm2
	vmovdqu	xmmword ptr [rcx + 2*rdi + 48], xmm3
	vcvttps2dq	ymm0, ymmword ptr [rdx + 4*rdi + 128]
	vextracti128	xmm1, ymm0, 1
	vpackusdw	xmm0, xmm0, xmm1
	vcvttps2dq	ymm1, ymmword ptr [rdx + 4*rdi + 160]
	vextracti128	xmm2, ymm1, 1
	vpackusdw	xmm1, xmm1, xmm2
	vcvttps2dq	ymm2, ymmword ptr [rdx + 4*rdi + 192]
	vextracti128	xmm3, ymm2, 1
	vpackusdw	xmm2, xmm2, xmm3
	vcvttps2dq	ymm3, ymmword ptr [rdx + 4*rdi + 224]
	vextracti128	xmm4, ymm3, 1
	vpackusdw	xmm3, xmm3, xmm4
	vmovdqu	xmmword ptr [rcx + 2*rdi + 64], xmm0
	vmovdqu	xmmword ptr [rcx + 2*rdi + 80], xmm1
	vmovdqu	xmmword ptr [rcx + 2*rdi + 96], xmm2
	vmovdqu	xmmword ptr [rcx + 2*rdi + 112], xmm3
	add	rdi, 64
	add	rax, 2
	jne	.LBB0_451
	jmp	.LBB0_798
.LBB0_452:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB0_802
# %bb.453:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_454:                              # =>This Inner Loop Header: Depth=1
	vcvttps2dq	ymm0, ymmword ptr [rdx + 4*rdi]
	vextracti128	xmm1, ymm0, 1
	vpackssdw	xmm0, xmm0, xmm1
	vcvttps2dq	ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vextracti128	xmm2, ymm1, 1
	vpackssdw	xmm1, xmm1, xmm2
	vcvttps2dq	ymm2, ymmword ptr [rdx + 4*rdi + 64]
	vextracti128	xmm3, ymm2, 1
	vpackssdw	xmm2, xmm2, xmm3
	vcvttps2dq	ymm3, ymmword ptr [rdx + 4*rdi + 96]
	vextracti128	xmm4, ymm3, 1
	vpackssdw	xmm3, xmm3, xmm4
	vmovdqu	xmmword ptr [rcx + 2*rdi], xmm0
	vmovdqu	xmmword ptr [rcx + 2*rdi + 16], xmm1
	vmovdqu	xmmword ptr [rcx + 2*rdi + 32], xmm2
	vmovdqu	xmmword ptr [rcx + 2*rdi + 48], xmm3
	vcvttps2dq	ymm0, ymmword ptr [rdx + 4*rdi + 128]
	vextracti128	xmm1, ymm0, 1
	vpackssdw	xmm0, xmm0, xmm1
	vcvttps2dq	ymm1, ymmword ptr [rdx + 4*rdi + 160]
	vextracti128	xmm2, ymm1, 1
	vpackssdw	xmm1, xmm1, xmm2
	vcvttps2dq	ymm2, ymmword ptr [rdx + 4*rdi + 192]
	vextracti128	xmm3, ymm2, 1
	vpackssdw	xmm2, xmm2, xmm3
	vcvttps2dq	ymm3, ymmword ptr [rdx + 4*rdi + 224]
	vextracti128	xmm4, ymm3, 1
	vpackssdw	xmm3, xmm3, xmm4
	vmovdqu	xmmword ptr [rcx + 2*rdi + 64], xmm0
	vmovdqu	xmmword ptr [rcx + 2*rdi + 80], xmm1
	vmovdqu	xmmword ptr [rcx + 2*rdi + 96], xmm2
	vmovdqu	xmmword ptr [rcx + 2*rdi + 112], xmm3
	add	rdi, 64
	add	rax, 2
	jne	.LBB0_454
	jmp	.LBB0_803
.LBB0_455:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_807
# %bb.456:
	mov	r10, r8
	and	r10, -2
	neg	r10
	xor	edi, edi
.LBB0_457:                              # =>This Inner Loop Header: Depth=1
	vcvttsd2si	rbx, qword ptr [rdx + 8*rdi + 8]
	vmovq	xmm0, rbx
	vcvttsd2si	rbx, qword ptr [rdx + 8*rdi]
	vmovq	xmm1, rbx
	vcvttsd2si	rbx, qword ptr [rdx + 8*rdi + 24]
	vpunpcklqdq	xmm8, xmm1, xmm0        # xmm8 = xmm1[0],xmm0[0]
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 16]
	vmovq	xmm1, rbx
	vcvttsd2si	rbx, qword ptr [rdx + 8*rdi + 56]
	vmovq	xmm2, rax
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 48]
	vpunpcklqdq	xmm1, xmm2, xmm1        # xmm1 = xmm2[0],xmm1[0]
	vmovq	xmm2, rbx
	vmovq	xmm3, rax
	vpunpcklqdq	xmm2, xmm3, xmm2        # xmm2 = xmm3[0],xmm2[0]
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 40]
	vmovq	xmm3, rax
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 32]
	vmovq	xmm4, rax
	vpunpcklqdq	xmm3, xmm4, xmm3        # xmm3 = xmm4[0],xmm3[0]
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 88]
	vmovq	xmm4, rax
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 80]
	vmovq	xmm5, rax
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 72]
	vpunpcklqdq	xmm4, xmm5, xmm4        # xmm4 = xmm5[0],xmm4[0]
	vcvttsd2si	rbx, qword ptr [rdx + 8*rdi + 64]
	vmovq	xmm5, rax
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 120]
	vmovq	xmm6, rbx
	vcvttsd2si	rbx, qword ptr [rdx + 8*rdi + 112]
	vpunpcklqdq	xmm5, xmm6, xmm5        # xmm5 = xmm6[0],xmm5[0]
	vmovq	xmm6, rax
	vmovq	xmm7, rbx
	vpunpcklqdq	xmm6, xmm7, xmm6        # xmm6 = xmm7[0],xmm6[0]
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 104]
	vmovq	xmm7, rax
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 96]
	vmovq	xmm0, rax
	vpunpcklqdq	xmm0, xmm0, xmm7        # xmm0 = xmm0[0],xmm7[0]
	vmovdqu	xmmword ptr [rcx + 8*rdi + 16], xmm1
	vmovdqu	xmmword ptr [rcx + 8*rdi], xmm8
	vmovdqu	xmmword ptr [rcx + 8*rdi + 32], xmm3
	vmovdqu	xmmword ptr [rcx + 8*rdi + 48], xmm2
	vmovdqu	xmmword ptr [rcx + 8*rdi + 64], xmm5
	vmovdqu	xmmword ptr [rcx + 8*rdi + 80], xmm4
	vmovdqu	xmmword ptr [rcx + 8*rdi + 96], xmm0
	vmovdqu	xmmword ptr [rcx + 8*rdi + 112], xmm6
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 136]
	vcvttsd2si	rbx, qword ptr [rdx + 8*rdi + 128]
	vmovq	xmm0, rax
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 152]
	vmovq	xmm1, rbx
	vcvttsd2si	rbx, qword ptr [rdx + 8*rdi + 144]
	vmovq	xmm2, rax
	vpunpcklqdq	xmm8, xmm1, xmm0        # xmm8 = xmm1[0],xmm0[0]
	vmovq	xmm1, rbx
	vpunpcklqdq	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0]
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 184]
	vmovq	xmm2, rax
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 176]
	vmovq	xmm3, rax
	vpunpcklqdq	xmm2, xmm3, xmm2        # xmm2 = xmm3[0],xmm2[0]
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 168]
	vmovq	xmm3, rax
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 160]
	vmovq	xmm4, rax
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 216]
	vmovq	xmm5, rax
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 208]
	vmovq	xmm6, rax
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 200]
	vmovq	xmm7, rax
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 192]
	vpunpcklqdq	xmm3, xmm4, xmm3        # xmm3 = xmm4[0],xmm3[0]
	vpunpcklqdq	xmm4, xmm6, xmm5        # xmm4 = xmm6[0],xmm5[0]
	vmovq	xmm5, rax
	vpunpcklqdq	xmm5, xmm5, xmm7        # xmm5 = xmm5[0],xmm7[0]
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 248]
	vmovq	xmm6, rax
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 240]
	vmovq	xmm7, rax
	vpunpcklqdq	xmm6, xmm7, xmm6        # xmm6 = xmm7[0],xmm6[0]
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 232]
	vmovq	xmm7, rax
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 224]
	vmovq	xmm0, rax
	vpunpcklqdq	xmm0, xmm0, xmm7        # xmm0 = xmm0[0],xmm7[0]
	vmovdqu	xmmword ptr [rcx + 8*rdi + 144], xmm1
	vmovdqu	xmmword ptr [rcx + 8*rdi + 128], xmm8
	vmovdqu	xmmword ptr [rcx + 8*rdi + 160], xmm3
	vmovdqu	xmmword ptr [rcx + 8*rdi + 176], xmm2
	vmovdqu	xmmword ptr [rcx + 8*rdi + 192], xmm5
	vmovdqu	xmmword ptr [rcx + 8*rdi + 208], xmm4
	vmovdqu	xmmword ptr [rcx + 8*rdi + 224], xmm0
	vmovdqu	xmmword ptr [rcx + 8*rdi + 240], xmm6
	add	rdi, 32
	add	r10, 2
	jne	.LBB0_457
	jmp	.LBB0_808
.LBB0_458:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_812
# %bb.459:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_460:                              # =>This Inner Loop Header: Depth=1
	vcvtpd2ps	xmm0, ymmword ptr [rdx + 8*rdi]
	vcvtpd2ps	xmm1, ymmword ptr [rdx + 8*rdi + 32]
	vcvtpd2ps	xmm2, ymmword ptr [rdx + 8*rdi + 64]
	vcvtpd2ps	xmm3, ymmword ptr [rdx + 8*rdi + 96]
	vmovupd	xmmword ptr [rcx + 4*rdi], xmm0
	vmovupd	xmmword ptr [rcx + 4*rdi + 16], xmm1
	vmovupd	xmmword ptr [rcx + 4*rdi + 32], xmm2
	vmovupd	xmmword ptr [rcx + 4*rdi + 48], xmm3
	vcvtpd2ps	xmm0, ymmword ptr [rdx + 8*rdi + 128]
	vcvtpd2ps	xmm1, ymmword ptr [rdx + 8*rdi + 160]
	vcvtpd2ps	xmm2, ymmword ptr [rdx + 8*rdi + 192]
	vcvtpd2ps	xmm3, ymmword ptr [rdx + 8*rdi + 224]
	vmovupd	xmmword ptr [rcx + 4*rdi + 64], xmm0
	vmovupd	xmmword ptr [rcx + 4*rdi + 80], xmm1
	vmovupd	xmmword ptr [rcx + 4*rdi + 96], xmm2
	vmovupd	xmmword ptr [rcx + 4*rdi + 112], xmm3
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_460
	jmp	.LBB0_813
.LBB0_461:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_817
# %bb.462:
	mov	r10, r8
	and	r10, -2
	neg	r10
	xor	edi, edi
.LBB0_463:                              # =>This Inner Loop Header: Depth=1
	vcvttss2si	rbx, dword ptr [rdx + 4*rdi + 4]
	vmovq	xmm0, rbx
	vcvttss2si	rbx, dword ptr [rdx + 4*rdi]
	vmovq	xmm1, rbx
	vcvttss2si	rbx, dword ptr [rdx + 4*rdi + 12]
	vpunpcklqdq	xmm8, xmm1, xmm0        # xmm8 = xmm1[0],xmm0[0]
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 8]
	vmovq	xmm1, rbx
	vcvttss2si	rbx, dword ptr [rdx + 4*rdi + 28]
	vmovq	xmm2, rax
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 24]
	vpunpcklqdq	xmm1, xmm2, xmm1        # xmm1 = xmm2[0],xmm1[0]
	vmovq	xmm2, rbx
	vmovq	xmm3, rax
	vpunpcklqdq	xmm2, xmm3, xmm2        # xmm2 = xmm3[0],xmm2[0]
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 20]
	vmovq	xmm3, rax
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 16]
	vmovq	xmm4, rax
	vpunpcklqdq	xmm3, xmm4, xmm3        # xmm3 = xmm4[0],xmm3[0]
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 44]
	vmovq	xmm4, rax
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 40]
	vmovq	xmm5, rax
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 36]
	vpunpcklqdq	xmm4, xmm5, xmm4        # xmm4 = xmm5[0],xmm4[0]
	vcvttss2si	rbx, dword ptr [rdx + 4*rdi + 32]
	vmovq	xmm5, rax
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 60]
	vmovq	xmm6, rbx
	vcvttss2si	rbx, dword ptr [rdx + 4*rdi + 56]
	vpunpcklqdq	xmm5, xmm6, xmm5        # xmm5 = xmm6[0],xmm5[0]
	vmovq	xmm6, rax
	vmovq	xmm7, rbx
	vpunpcklqdq	xmm6, xmm7, xmm6        # xmm6 = xmm7[0],xmm6[0]
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 52]
	vmovq	xmm7, rax
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 48]
	vmovq	xmm0, rax
	vpunpcklqdq	xmm0, xmm0, xmm7        # xmm0 = xmm0[0],xmm7[0]
	vmovdqu	xmmword ptr [rcx + 8*rdi + 16], xmm1
	vmovdqu	xmmword ptr [rcx + 8*rdi], xmm8
	vmovdqu	xmmword ptr [rcx + 8*rdi + 32], xmm3
	vmovdqu	xmmword ptr [rcx + 8*rdi + 48], xmm2
	vmovdqu	xmmword ptr [rcx + 8*rdi + 64], xmm5
	vmovdqu	xmmword ptr [rcx + 8*rdi + 80], xmm4
	vmovdqu	xmmword ptr [rcx + 8*rdi + 96], xmm0
	vmovdqu	xmmword ptr [rcx + 8*rdi + 112], xmm6
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 68]
	vcvttss2si	rbx, dword ptr [rdx + 4*rdi + 64]
	vmovq	xmm0, rax
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 76]
	vmovq	xmm1, rbx
	vcvttss2si	rbx, dword ptr [rdx + 4*rdi + 72]
	vmovq	xmm2, rax
	vpunpcklqdq	xmm8, xmm1, xmm0        # xmm8 = xmm1[0],xmm0[0]
	vmovq	xmm1, rbx
	vpunpcklqdq	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0]
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 92]
	vmovq	xmm2, rax
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 88]
	vmovq	xmm3, rax
	vpunpcklqdq	xmm2, xmm3, xmm2        # xmm2 = xmm3[0],xmm2[0]
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 84]
	vmovq	xmm3, rax
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 80]
	vmovq	xmm4, rax
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 108]
	vmovq	xmm5, rax
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 104]
	vmovq	xmm6, rax
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 100]
	vmovq	xmm7, rax
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 96]
	vpunpcklqdq	xmm3, xmm4, xmm3        # xmm3 = xmm4[0],xmm3[0]
	vpunpcklqdq	xmm4, xmm6, xmm5        # xmm4 = xmm6[0],xmm5[0]
	vmovq	xmm5, rax
	vpunpcklqdq	xmm5, xmm5, xmm7        # xmm5 = xmm5[0],xmm7[0]
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 124]
	vmovq	xmm6, rax
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 120]
	vmovq	xmm7, rax
	vpunpcklqdq	xmm6, xmm7, xmm6        # xmm6 = xmm7[0],xmm6[0]
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 116]
	vmovq	xmm7, rax
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 112]
	vmovq	xmm0, rax
	vpunpcklqdq	xmm0, xmm0, xmm7        # xmm0 = xmm0[0],xmm7[0]
	vmovdqu	xmmword ptr [rcx + 8*rdi + 144], xmm1
	vmovdqu	xmmword ptr [rcx + 8*rdi + 128], xmm8
	vmovdqu	xmmword ptr [rcx + 8*rdi + 160], xmm3
	vmovdqu	xmmword ptr [rcx + 8*rdi + 176], xmm2
	vmovdqu	xmmword ptr [rcx + 8*rdi + 192], xmm5
	vmovdqu	xmmword ptr [rcx + 8*rdi + 208], xmm4
	vmovdqu	xmmword ptr [rcx + 8*rdi + 224], xmm0
	vmovdqu	xmmword ptr [rcx + 8*rdi + 240], xmm6
	add	rdi, 32
	add	r10, 2
	jne	.LBB0_463
	jmp	.LBB0_818
.LBB0_467:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB0_822
# %bb.468:
	mov	rax, r8
	and	rax, -2
	neg	rax
	vpbroadcastd	ymm0, dword ptr [rip + .LCPI0_13] # ymm0 = [1258291200,1258291200,1258291200,1258291200,1258291200,1258291200,1258291200,1258291200]
	xor	edi, edi
	vpbroadcastd	ymm1, dword ptr [rip + .LCPI0_14] # ymm1 = [1392508928,1392508928,1392508928,1392508928,1392508928,1392508928,1392508928,1392508928]
	vbroadcastss	ymm2, dword ptr [rip + .LCPI0_15] # ymm2 = [5.49764202E+11,5.49764202E+11,5.49764202E+11,5.49764202E+11,5.49764202E+11,5.49764202E+11,5.49764202E+11,5.49764202E+11]
.LBB0_469:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm3, ymmword ptr [rdx + 4*rdi]
	vmovdqu	ymm4, ymmword ptr [rdx + 4*rdi + 32]
	vmovdqu	ymm5, ymmword ptr [rdx + 4*rdi + 64]
	vmovdqu	ymm6, ymmword ptr [rdx + 4*rdi + 96]
	vpblendw	ymm7, ymm3, ymm0, 170           # ymm7 = ymm3[0],ymm0[1],ymm3[2],ymm0[3],ymm3[4],ymm0[5],ymm3[6],ymm0[7],ymm3[8],ymm0[9],ymm3[10],ymm0[11],ymm3[12],ymm0[13],ymm3[14],ymm0[15]
	vpsrld	ymm3, ymm3, 16
	vpblendw	ymm3, ymm3, ymm1, 170           # ymm3 = ymm3[0],ymm1[1],ymm3[2],ymm1[3],ymm3[4],ymm1[5],ymm3[6],ymm1[7],ymm3[8],ymm1[9],ymm3[10],ymm1[11],ymm3[12],ymm1[13],ymm3[14],ymm1[15]
	vsubps	ymm3, ymm3, ymm2
	vaddps	ymm3, ymm7, ymm3
	vpblendw	ymm7, ymm4, ymm0, 170           # ymm7 = ymm4[0],ymm0[1],ymm4[2],ymm0[3],ymm4[4],ymm0[5],ymm4[6],ymm0[7],ymm4[8],ymm0[9],ymm4[10],ymm0[11],ymm4[12],ymm0[13],ymm4[14],ymm0[15]
	vpsrld	ymm4, ymm4, 16
	vpblendw	ymm4, ymm4, ymm1, 170           # ymm4 = ymm4[0],ymm1[1],ymm4[2],ymm1[3],ymm4[4],ymm1[5],ymm4[6],ymm1[7],ymm4[8],ymm1[9],ymm4[10],ymm1[11],ymm4[12],ymm1[13],ymm4[14],ymm1[15]
	vsubps	ymm4, ymm4, ymm2
	vaddps	ymm4, ymm7, ymm4
	vpblendw	ymm7, ymm5, ymm0, 170           # ymm7 = ymm5[0],ymm0[1],ymm5[2],ymm0[3],ymm5[4],ymm0[5],ymm5[6],ymm0[7],ymm5[8],ymm0[9],ymm5[10],ymm0[11],ymm5[12],ymm0[13],ymm5[14],ymm0[15]
	vpsrld	ymm5, ymm5, 16
	vpblendw	ymm5, ymm5, ymm1, 170           # ymm5 = ymm5[0],ymm1[1],ymm5[2],ymm1[3],ymm5[4],ymm1[5],ymm5[6],ymm1[7],ymm5[8],ymm1[9],ymm5[10],ymm1[11],ymm5[12],ymm1[13],ymm5[14],ymm1[15]
	vsubps	ymm5, ymm5, ymm2
	vaddps	ymm5, ymm7, ymm5
	vpblendw	ymm7, ymm6, ymm0, 170           # ymm7 = ymm6[0],ymm0[1],ymm6[2],ymm0[3],ymm6[4],ymm0[5],ymm6[6],ymm0[7],ymm6[8],ymm0[9],ymm6[10],ymm0[11],ymm6[12],ymm0[13],ymm6[14],ymm0[15]
	vpsrld	ymm6, ymm6, 16
	vpblendw	ymm6, ymm6, ymm1, 170           # ymm6 = ymm6[0],ymm1[1],ymm6[2],ymm1[3],ymm6[4],ymm1[5],ymm6[6],ymm1[7],ymm6[8],ymm1[9],ymm6[10],ymm1[11],ymm6[12],ymm1[13],ymm6[14],ymm1[15]
	vsubps	ymm6, ymm6, ymm2
	vaddps	ymm6, ymm7, ymm6
	vmovups	ymmword ptr [rcx + 4*rdi], ymm3
	vmovups	ymmword ptr [rcx + 4*rdi + 32], ymm4
	vmovups	ymmword ptr [rcx + 4*rdi + 64], ymm5
	vmovups	ymmword ptr [rcx + 4*rdi + 96], ymm6
	vmovdqu	ymm3, ymmword ptr [rdx + 4*rdi + 128]
	vmovdqu	ymm4, ymmword ptr [rdx + 4*rdi + 160]
	vmovdqu	ymm5, ymmword ptr [rdx + 4*rdi + 192]
	vmovdqu	ymm6, ymmword ptr [rdx + 4*rdi + 224]
	vpblendw	ymm7, ymm3, ymm0, 170           # ymm7 = ymm3[0],ymm0[1],ymm3[2],ymm0[3],ymm3[4],ymm0[5],ymm3[6],ymm0[7],ymm3[8],ymm0[9],ymm3[10],ymm0[11],ymm3[12],ymm0[13],ymm3[14],ymm0[15]
	vpsrld	ymm3, ymm3, 16
	vpblendw	ymm3, ymm3, ymm1, 170           # ymm3 = ymm3[0],ymm1[1],ymm3[2],ymm1[3],ymm3[4],ymm1[5],ymm3[6],ymm1[7],ymm3[8],ymm1[9],ymm3[10],ymm1[11],ymm3[12],ymm1[13],ymm3[14],ymm1[15]
	vsubps	ymm3, ymm3, ymm2
	vaddps	ymm3, ymm7, ymm3
	vpblendw	ymm7, ymm4, ymm0, 170           # ymm7 = ymm4[0],ymm0[1],ymm4[2],ymm0[3],ymm4[4],ymm0[5],ymm4[6],ymm0[7],ymm4[8],ymm0[9],ymm4[10],ymm0[11],ymm4[12],ymm0[13],ymm4[14],ymm0[15]
	vpsrld	ymm4, ymm4, 16
	vpblendw	ymm4, ymm4, ymm1, 170           # ymm4 = ymm4[0],ymm1[1],ymm4[2],ymm1[3],ymm4[4],ymm1[5],ymm4[6],ymm1[7],ymm4[8],ymm1[9],ymm4[10],ymm1[11],ymm4[12],ymm1[13],ymm4[14],ymm1[15]
	vsubps	ymm4, ymm4, ymm2
	vaddps	ymm4, ymm7, ymm4
	vpblendw	ymm7, ymm5, ymm0, 170           # ymm7 = ymm5[0],ymm0[1],ymm5[2],ymm0[3],ymm5[4],ymm0[5],ymm5[6],ymm0[7],ymm5[8],ymm0[9],ymm5[10],ymm0[11],ymm5[12],ymm0[13],ymm5[14],ymm0[15]
	vpsrld	ymm5, ymm5, 16
	vpblendw	ymm5, ymm5, ymm1, 170           # ymm5 = ymm5[0],ymm1[1],ymm5[2],ymm1[3],ymm5[4],ymm1[5],ymm5[6],ymm1[7],ymm5[8],ymm1[9],ymm5[10],ymm1[11],ymm5[12],ymm1[13],ymm5[14],ymm1[15]
	vsubps	ymm5, ymm5, ymm2
	vaddps	ymm5, ymm7, ymm5
	vpblendw	ymm7, ymm6, ymm0, 170           # ymm7 = ymm6[0],ymm0[1],ymm6[2],ymm0[3],ymm6[4],ymm0[5],ymm6[6],ymm0[7],ymm6[8],ymm0[9],ymm6[10],ymm0[11],ymm6[12],ymm0[13],ymm6[14],ymm0[15]
	vpsrld	ymm6, ymm6, 16
	vpblendw	ymm6, ymm6, ymm1, 170           # ymm6 = ymm6[0],ymm1[1],ymm6[2],ymm1[3],ymm6[4],ymm1[5],ymm6[6],ymm1[7],ymm6[8],ymm1[9],ymm6[10],ymm1[11],ymm6[12],ymm1[13],ymm6[14],ymm1[15]
	vsubps	ymm6, ymm6, ymm2
	vaddps	ymm6, ymm7, ymm6
	vmovups	ymmword ptr [rcx + 4*rdi + 128], ymm3
	vmovups	ymmword ptr [rcx + 4*rdi + 160], ymm4
	vmovups	ymmword ptr [rcx + 4*rdi + 192], ymm5
	vmovups	ymmword ptr [rcx + 4*rdi + 224], ymm6
	add	rdi, 64
	add	rax, 2
	jne	.LBB0_469
	jmp	.LBB0_823
.LBB0_473:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r10, rax
	shr	r10, 2
	add	r10, 1
	mov	r8d, r10d
	and	r8d, 3
	cmp	rax, 12
	jae	.LBB0_657
# %bb.474:
	xor	eax, eax
	jmp	.LBB0_659
.LBB0_475:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB0_827
# %bb.476:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_477:                              # =>This Inner Loop Header: Depth=1
	vpmovzxwd	ymm0, xmmword ptr [rdx + 2*rdi] # ymm0 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	vpmovzxwd	ymm1, xmmword ptr [rdx + 2*rdi + 16] # ymm1 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	vpmovzxwd	ymm2, xmmword ptr [rdx + 2*rdi + 32] # ymm2 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	vpmovzxwd	ymm3, xmmword ptr [rdx + 2*rdi + 48] # ymm3 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	vcvtdq2ps	ymm0, ymm0
	vcvtdq2ps	ymm1, ymm1
	vcvtdq2ps	ymm2, ymm2
	vcvtdq2ps	ymm3, ymm3
	vmovups	ymmword ptr [rcx + 4*rdi], ymm0
	vmovups	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + 4*rdi + 96], ymm3
	vpmovzxwd	ymm0, xmmword ptr [rdx + 2*rdi + 64] # ymm0 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	vpmovzxwd	ymm1, xmmword ptr [rdx + 2*rdi + 80] # ymm1 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	vpmovzxwd	ymm2, xmmword ptr [rdx + 2*rdi + 96] # ymm2 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	vpmovzxwd	ymm3, xmmword ptr [rdx + 2*rdi + 112] # ymm3 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	vcvtdq2ps	ymm0, ymm0
	vcvtdq2ps	ymm1, ymm1
	vcvtdq2ps	ymm2, ymm2
	vcvtdq2ps	ymm3, ymm3
	vmovups	ymmword ptr [rcx + 4*rdi + 128], ymm0
	vmovups	ymmword ptr [rcx + 4*rdi + 160], ymm1
	vmovups	ymmword ptr [rcx + 4*rdi + 192], ymm2
	vmovups	ymmword ptr [rcx + 4*rdi + 224], ymm3
	add	rdi, 64
	add	rax, 2
	jne	.LBB0_477
	jmp	.LBB0_828
.LBB0_478:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB0_832
# %bb.479:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_480:                              # =>This Inner Loop Header: Depth=1
	vpmovsxwd	ymm0, xmmword ptr [rdx + 2*rdi]
	vpmovsxwd	ymm1, xmmword ptr [rdx + 2*rdi + 16]
	vpmovsxwd	ymm2, xmmword ptr [rdx + 2*rdi + 32]
	vpmovsxwd	ymm3, xmmword ptr [rdx + 2*rdi + 48]
	vcvtdq2ps	ymm0, ymm0
	vcvtdq2ps	ymm1, ymm1
	vcvtdq2ps	ymm2, ymm2
	vcvtdq2ps	ymm3, ymm3
	vmovups	ymmword ptr [rcx + 4*rdi], ymm0
	vmovups	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + 4*rdi + 96], ymm3
	vpmovsxwd	ymm0, xmmword ptr [rdx + 2*rdi + 64]
	vpmovsxwd	ymm1, xmmword ptr [rdx + 2*rdi + 80]
	vpmovsxwd	ymm2, xmmword ptr [rdx + 2*rdi + 96]
	vpmovsxwd	ymm3, xmmword ptr [rdx + 2*rdi + 112]
	vcvtdq2ps	ymm0, ymm0
	vcvtdq2ps	ymm1, ymm1
	vcvtdq2ps	ymm2, ymm2
	vcvtdq2ps	ymm3, ymm3
	vmovups	ymmword ptr [rcx + 4*rdi + 128], ymm0
	vmovups	ymmword ptr [rcx + 4*rdi + 160], ymm1
	vmovups	ymmword ptr [rcx + 4*rdi + 192], ymm2
	vmovups	ymmword ptr [rcx + 4*rdi + 224], ymm3
	add	rdi, 64
	add	rax, 2
	jne	.LBB0_480
	jmp	.LBB0_833
.LBB0_481:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_837
# %bb.482:
	mov	r10, r8
	and	r10, -2
	neg	r10
	xor	edi, edi
.LBB0_483:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	xmm0, xmmword ptr [rdx + 8*rdi]
	vpextrq	rax, xmm0, 1
	vmovdqu	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	vcvtsi2ss	xmm2, xmm8, rax
	vmovq	rax, xmm0
	vcvtsi2ss	xmm0, xmm8, rax
	vmovq	rax, xmm1
	vcvtsi2ss	xmm3, xmm8, rax
	vpextrq	rax, xmm1, 1
	vcvtsi2ss	xmm1, xmm8, rax
	vmovdqu	xmm4, xmmword ptr [rdx + 8*rdi + 32]
	vpextrq	rax, xmm4, 1
	vmovdqu	xmm5, xmmword ptr [rdx + 8*rdi + 48]
	vcvtsi2ss	xmm6, xmm8, rax
	vmovq	rax, xmm4
	vcvtsi2ss	xmm4, xmm8, rax
	vmovq	rax, xmm5
	vcvtsi2ss	xmm7, xmm8, rax
	vinsertps	xmm0, xmm0, xmm2, 16    # xmm0 = xmm0[0],xmm2[0],xmm0[2,3]
	vinsertps	xmm0, xmm0, xmm3, 32    # xmm0 = xmm0[0,1],xmm3[0],xmm0[3]
	vpextrq	rax, xmm5, 1
	vinsertps	xmm0, xmm0, xmm1, 48    # xmm0 = xmm0[0,1,2],xmm1[0]
	vcvtsi2ss	xmm1, xmm8, rax
	vinsertps	xmm2, xmm4, xmm6, 16    # xmm2 = xmm4[0],xmm6[0],xmm4[2,3]
	vmovdqu	xmm3, xmmword ptr [rdx + 8*rdi + 64]
	vpextrq	rax, xmm3, 1
	vcvtsi2ss	xmm4, xmm8, rax
	vmovq	rax, xmm3
	vcvtsi2ss	xmm3, xmm8, rax
	vmovdqu	xmm5, xmmword ptr [rdx + 8*rdi + 80]
	vmovq	rax, xmm5
	vcvtsi2ss	xmm6, xmm8, rax
	vinsertps	xmm2, xmm2, xmm7, 32    # xmm2 = xmm2[0,1],xmm7[0],xmm2[3]
	vinsertps	xmm1, xmm2, xmm1, 48    # xmm1 = xmm2[0,1,2],xmm1[0]
	vpextrq	rax, xmm5, 1
	vinsertps	xmm2, xmm3, xmm4, 16    # xmm2 = xmm3[0],xmm4[0],xmm3[2,3]
	vcvtsi2ss	xmm3, xmm8, rax
	vinsertps	xmm2, xmm2, xmm6, 32    # xmm2 = xmm2[0,1],xmm6[0],xmm2[3]
	vmovdqu	xmm4, xmmword ptr [rdx + 8*rdi + 96]
	vpextrq	rax, xmm4, 1
	vcvtsi2ss	xmm5, xmm8, rax
	vmovq	rax, xmm4
	vcvtsi2ss	xmm4, xmm8, rax
	vmovdqu	xmm6, xmmword ptr [rdx + 8*rdi + 112]
	vmovq	rax, xmm6
	vcvtsi2ss	xmm7, xmm8, rax
	vinsertps	xmm2, xmm2, xmm3, 48    # xmm2 = xmm2[0,1,2],xmm3[0]
	vinsertps	xmm3, xmm4, xmm5, 16    # xmm3 = xmm4[0],xmm5[0],xmm4[2,3]
	vpextrq	rax, xmm6, 1
	vinsertps	xmm3, xmm3, xmm7, 32    # xmm3 = xmm3[0,1],xmm7[0],xmm3[3]
	vcvtsi2ss	xmm4, xmm8, rax
	vinsertps	xmm3, xmm3, xmm4, 48    # xmm3 = xmm3[0,1,2],xmm4[0]
	vmovups	xmmword ptr [rcx + 4*rdi], xmm0
	vmovups	xmmword ptr [rcx + 4*rdi + 16], xmm1
	vmovups	xmmword ptr [rcx + 4*rdi + 32], xmm2
	vmovups	xmmword ptr [rcx + 4*rdi + 48], xmm3
	vmovdqu	xmm0, xmmword ptr [rdx + 8*rdi + 128]
	vpextrq	rax, xmm0, 1
	vmovdqu	xmm1, xmmword ptr [rdx + 8*rdi + 144]
	vcvtsi2ss	xmm2, xmm8, rax
	vmovq	rax, xmm0
	vcvtsi2ss	xmm0, xmm8, rax
	vmovq	rax, xmm1
	vcvtsi2ss	xmm3, xmm8, rax
	vpextrq	rax, xmm1, 1
	vcvtsi2ss	xmm1, xmm8, rax
	vmovdqu	xmm4, xmmword ptr [rdx + 8*rdi + 160]
	vpextrq	rax, xmm4, 1
	vcvtsi2ss	xmm5, xmm8, rax
	vmovq	rax, xmm4
	vcvtsi2ss	xmm4, xmm8, rax
	vinsertps	xmm0, xmm0, xmm2, 16    # xmm0 = xmm0[0],xmm2[0],xmm0[2,3]
	vmovdqu	xmm2, xmmword ptr [rdx + 8*rdi + 176]
	vpextrq	r11, xmm2, 1
	vmovq	rax, xmm2
	vcvtsi2ss	xmm2, xmm8, rax
	vinsertps	xmm0, xmm0, xmm3, 32    # xmm0 = xmm0[0,1],xmm3[0],xmm0[3]
	vcvtsi2ss	xmm3, xmm8, r11
	vinsertps	xmm0, xmm0, xmm1, 48    # xmm0 = xmm0[0,1,2],xmm1[0]
	vmovdqu	xmm1, xmmword ptr [rdx + 8*rdi + 192]
	vpextrq	rax, xmm1, 1
	vinsertps	xmm4, xmm4, xmm5, 16    # xmm4 = xmm4[0],xmm5[0],xmm4[2,3]
	vcvtsi2ss	xmm5, xmm8, rax
	vmovq	rax, xmm1
	vcvtsi2ss	xmm1, xmm8, rax
	vinsertps	xmm2, xmm4, xmm2, 32    # xmm2 = xmm4[0,1],xmm2[0],xmm4[3]
	vmovdqu	xmm4, xmmword ptr [rdx + 8*rdi + 208]
	vpextrq	r11, xmm4, 1
	vmovq	rax, xmm4
	vcvtsi2ss	xmm4, xmm8, rax
	vinsertps	xmm2, xmm2, xmm3, 48    # xmm2 = xmm2[0,1,2],xmm3[0]
	vcvtsi2ss	xmm3, xmm8, r11
	vinsertps	xmm1, xmm1, xmm5, 16    # xmm1 = xmm1[0],xmm5[0],xmm1[2,3]
	vmovdqu	xmm5, xmmword ptr [rdx + 8*rdi + 224]
	vpextrq	rax, xmm5, 1
	vinsertps	xmm1, xmm1, xmm4, 32    # xmm1 = xmm1[0,1],xmm4[0],xmm1[3]
	vcvtsi2ss	xmm4, xmm8, rax
	vmovq	rax, xmm5
	vcvtsi2ss	xmm5, xmm8, rax
	vinsertps	xmm1, xmm1, xmm3, 48    # xmm1 = xmm1[0,1,2],xmm3[0]
	vmovdqu	xmm3, xmmword ptr [rdx + 8*rdi + 240]
	vpextrq	r11, xmm3, 1
	vmovq	rax, xmm3
	vcvtsi2ss	xmm3, xmm8, rax
	vinsertps	xmm4, xmm5, xmm4, 16    # xmm4 = xmm5[0],xmm4[0],xmm5[2,3]
	vcvtsi2ss	xmm5, xmm8, r11
	vinsertps	xmm3, xmm4, xmm3, 32    # xmm3 = xmm4[0,1],xmm3[0],xmm4[3]
	vinsertps	xmm3, xmm3, xmm5, 48    # xmm3 = xmm3[0,1,2],xmm5[0]
	vmovups	xmmword ptr [rcx + 4*rdi + 64], xmm0
	vmovups	xmmword ptr [rcx + 4*rdi + 80], xmm2
	vmovups	xmmword ptr [rcx + 4*rdi + 96], xmm1
	vmovups	xmmword ptr [rcx + 4*rdi + 112], xmm3
	add	rdi, 32
	add	r10, 2
	jne	.LBB0_483
	jmp	.LBB0_838
.LBB0_487:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB0_842
# %bb.488:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_489:                              # =>This Inner Loop Header: Depth=1
	vcvtdq2ps	ymm0, ymmword ptr [rdx + 4*rdi]
	vcvtdq2ps	ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vcvtdq2ps	ymm2, ymmword ptr [rdx + 4*rdi + 64]
	vcvtdq2ps	ymm3, ymmword ptr [rdx + 4*rdi + 96]
	vmovups	ymmword ptr [rcx + 4*rdi], ymm0
	vmovups	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + 4*rdi + 96], ymm3
	vcvtdq2ps	ymm0, ymmword ptr [rdx + 4*rdi + 128]
	vcvtdq2ps	ymm1, ymmword ptr [rdx + 4*rdi + 160]
	vcvtdq2ps	ymm2, ymmword ptr [rdx + 4*rdi + 192]
	vcvtdq2ps	ymm3, ymmword ptr [rdx + 4*rdi + 224]
	vmovups	ymmword ptr [rcx + 4*rdi + 128], ymm0
	vmovups	ymmword ptr [rcx + 4*rdi + 160], ymm1
	vmovups	ymmword ptr [rcx + 4*rdi + 192], ymm2
	vmovups	ymmword ptr [rcx + 4*rdi + 224], ymm3
	add	rdi, 64
	add	rax, 2
	jne	.LBB0_489
	jmp	.LBB0_843
.LBB0_496:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_696
# %bb.497:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_498:                              # =>This Inner Loop Header: Depth=1
	vcvttpd2dq	xmm0, ymmword ptr [rdx + 8*rdi]
	vcvttpd2dq	xmm1, ymmword ptr [rdx + 8*rdi + 32]
	vcvttpd2dq	xmm2, ymmword ptr [rdx + 8*rdi + 64]
	vcvttpd2dq	xmm3, ymmword ptr [rdx + 8*rdi + 96]
	vmovupd	xmmword ptr [rcx + 4*rdi], xmm0
	vmovupd	xmmword ptr [rcx + 4*rdi + 16], xmm1
	vmovupd	xmmword ptr [rcx + 4*rdi + 32], xmm2
	vmovupd	xmmword ptr [rcx + 4*rdi + 48], xmm3
	vcvttpd2dq	xmm0, ymmword ptr [rdx + 8*rdi + 128]
	vcvttpd2dq	xmm1, ymmword ptr [rdx + 8*rdi + 160]
	vcvttpd2dq	xmm2, ymmword ptr [rdx + 8*rdi + 192]
	vcvttpd2dq	xmm3, ymmword ptr [rdx + 8*rdi + 224]
	vmovupd	xmmword ptr [rcx + 4*rdi + 64], xmm0
	vmovupd	xmmword ptr [rcx + 4*rdi + 80], xmm1
	vmovupd	xmmword ptr [rcx + 4*rdi + 96], xmm2
	vmovupd	xmmword ptr [rcx + 4*rdi + 112], xmm3
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_498
	jmp	.LBB0_697
.LBB0_499:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB0_701
# %bb.500:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_501:                              # =>This Inner Loop Header: Depth=1
	vcvttps2dq	ymm0, ymmword ptr [rdx + 4*rdi]
	vcvttps2dq	ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vcvttps2dq	ymm2, ymmword ptr [rdx + 4*rdi + 64]
	vcvttps2dq	ymm3, ymmword ptr [rdx + 4*rdi + 96]
	vmovups	ymmword ptr [rcx + 4*rdi], ymm0
	vmovups	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + 4*rdi + 96], ymm3
	vcvttps2dq	ymm0, ymmword ptr [rdx + 4*rdi + 128]
	vcvttps2dq	ymm1, ymmword ptr [rdx + 4*rdi + 160]
	vcvttps2dq	ymm2, ymmword ptr [rdx + 4*rdi + 192]
	vcvttps2dq	ymm3, ymmword ptr [rdx + 4*rdi + 224]
	vmovupd	ymmword ptr [rcx + 4*rdi + 128], ymm0
	vmovupd	ymmword ptr [rcx + 4*rdi + 160], ymm1
	vmovupd	ymmword ptr [rcx + 4*rdi + 192], ymm2
	vmovupd	ymmword ptr [rcx + 4*rdi + 224], ymm3
	add	rdi, 64
	add	rax, 2
	jne	.LBB0_501
	jmp	.LBB0_702
.LBB0_560:
	xor	edi, edi
.LBB0_561:
	test	r8b, 1
	je	.LBB0_563
# %bb.562:
	vpxor	xmm0, xmm0, xmm0
	vpblendw	xmm1, xmm0, xmmword ptr [rdx + 8*rdi], 17 # xmm1 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm2, xmm0, xmmword ptr [rdx + 8*rdi + 16], 17 # xmm2 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm3, xmm0, xmmword ptr [rdx + 8*rdi + 32], 17 # xmm3 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm4, xmm0, xmmword ptr [rdx + 8*rdi + 48], 17 # xmm4 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm5, xmm0, xmmword ptr [rdx + 8*rdi + 64], 17 # xmm5 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm6, xmm0, xmmword ptr [rdx + 8*rdi + 80], 17 # xmm6 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm7, xmm0, xmmword ptr [rdx + 8*rdi + 96], 17 # xmm7 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm0, xmm0, xmmword ptr [rdx + 8*rdi + 112], 17 # xmm0 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vinserti128	ymm0, ymm6, xmm0, 1
	vinserti128	ymm5, ymm5, xmm7, 1
	vpackusdw	ymm0, ymm5, ymm0
	vpackusdw	ymm0, ymm0, ymm0
	vinserti128	ymm2, ymm2, xmm4, 1
	vinserti128	ymm1, ymm1, xmm3, 1
	vpackusdw	ymm1, ymm1, ymm2
	vpackusdw	ymm1, ymm1, ymm0
	vpunpcklqdq	ymm0, ymm1, ymm0        # ymm0 = ymm1[0],ymm0[0],ymm1[2],ymm0[2]
	vpermq	ymm0, ymm0, 216                 # ymm0 = ymm0[0,2,1,3]
	vmovdqu	ymmword ptr [rcx + 2*rdi], ymm0
.LBB0_563:
	cmp	rsi, r9
	je	.LBB0_1031
	.p2align	4, 0x90
.LBB0_564:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 8*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_564
	jmp	.LBB0_1031
.LBB0_565:
	xor	edi, edi
.LBB0_566:
	test	r8b, 1
	je	.LBB0_568
# %bb.567:
	vmovdqu	ymm0, ymmword ptr [rdx + 4*rdi]
	vmovdqu	ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vmovdqu	ymm2, ymmword ptr [rdx + 4*rdi + 64]
	vmovdqu	ymm3, ymmword ptr [rdx + 4*rdi + 96]
	vmovdqa	ymm4, ymmword ptr [rip + .LCPI0_11] # ymm4 = [0,1,4,5,8,9,12,13,8,9,12,13,12,13,14,15,16,17,20,21,24,25,28,29,24,25,28,29,28,29,30,31]
	vpshufb	ymm0, ymm0, ymm4
	vpermq	ymm0, ymm0, 232                 # ymm0 = ymm0[0,2,2,3]
	vpshufb	ymm1, ymm1, ymm4
	vpermq	ymm1, ymm1, 232                 # ymm1 = ymm1[0,2,2,3]
	vpshufb	ymm2, ymm2, ymm4
	vpermq	ymm2, ymm2, 232                 # ymm2 = ymm2[0,2,2,3]
	vpshufb	ymm3, ymm3, ymm4
	vpermq	ymm3, ymm3, 232                 # ymm3 = ymm3[0,2,2,3]
	vmovdqu	xmmword ptr [rcx + 2*rdi], xmm0
	vmovdqu	xmmword ptr [rcx + 2*rdi + 16], xmm1
	vmovdqu	xmmword ptr [rcx + 2*rdi + 32], xmm2
	vmovdqu	xmmword ptr [rcx + 2*rdi + 48], xmm3
.LBB0_568:
	cmp	rsi, r9
	je	.LBB0_1031
	.p2align	4, 0x90
.LBB0_569:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 4*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_569
	jmp	.LBB0_1031
.LBB0_570:
	xor	edi, edi
.LBB0_571:
	test	r8b, 1
	je	.LBB0_573
# %bb.572:
	vpmovsxdq	ymm0, xmmword ptr [rdx + 4*rdi]
	vpmovsxdq	ymm1, xmmword ptr [rdx + 4*rdi + 16]
	vpmovsxdq	ymm2, xmmword ptr [rdx + 4*rdi + 32]
	vpmovsxdq	ymm3, xmmword ptr [rdx + 4*rdi + 48]
	vmovdqu	ymmword ptr [rcx + 8*rdi], ymm0
	vmovdqu	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovdqu	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovdqu	ymmword ptr [rcx + 8*rdi + 96], ymm3
.LBB0_573:
	cmp	rsi, r9
	je	.LBB0_1031
	.p2align	4, 0x90
.LBB0_574:                              # =>This Inner Loop Header: Depth=1
	movsxd	rax, dword ptr [rdx + 4*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_574
	jmp	.LBB0_1031
.LBB0_575:
	xor	edi, edi
.LBB0_576:
	test	r8b, 1
	je	.LBB0_578
# %bb.577:
	vmovups	xmm0, xmmword ptr [rdx + 8*rdi]
	vmovups	xmm1, xmmword ptr [rdx + 8*rdi + 32]
	vmovups	xmm2, xmmword ptr [rdx + 8*rdi + 64]
	vmovups	xmm3, xmmword ptr [rdx + 8*rdi + 96]
	vshufps	xmm0, xmm0, xmmword ptr [rdx + 8*rdi + 16], 136 # xmm0 = xmm0[0,2],mem[0,2]
	vshufps	xmm1, xmm1, xmmword ptr [rdx + 8*rdi + 48], 136 # xmm1 = xmm1[0,2],mem[0,2]
	vshufps	xmm2, xmm2, xmmword ptr [rdx + 8*rdi + 80], 136 # xmm2 = xmm2[0,2],mem[0,2]
	vshufps	xmm3, xmm3, xmmword ptr [rdx + 8*rdi + 112], 136 # xmm3 = xmm3[0,2],mem[0,2]
	vmovups	xmmword ptr [rcx + 4*rdi], xmm0
	vmovups	xmmword ptr [rcx + 4*rdi + 16], xmm1
	vmovups	xmmword ptr [rcx + 4*rdi + 32], xmm2
	vmovups	xmmword ptr [rcx + 4*rdi + 48], xmm3
.LBB0_578:
	cmp	rsi, r9
	je	.LBB0_1031
	.p2align	4, 0x90
.LBB0_579:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 8*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_579
	jmp	.LBB0_1031
.LBB0_580:
	xor	edi, edi
.LBB0_581:
	test	r8b, 1
	je	.LBB0_583
# %bb.582:
	vpmovzxwd	ymm0, xmmword ptr [rdx + 2*rdi] # ymm0 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	vpmovzxwd	ymm1, xmmword ptr [rdx + 2*rdi + 16] # ymm1 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	vpmovzxwd	ymm2, xmmword ptr [rdx + 2*rdi + 32] # ymm2 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	vpmovzxwd	ymm3, xmmword ptr [rdx + 2*rdi + 48] # ymm3 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	vmovdqu	ymmword ptr [rcx + 4*rdi], ymm0
	vmovdqu	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovdqu	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovdqu	ymmword ptr [rcx + 4*rdi + 96], ymm3
.LBB0_583:
	cmp	rsi, r9
	je	.LBB0_1031
	.p2align	4, 0x90
.LBB0_584:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 2*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_584
	jmp	.LBB0_1031
.LBB0_585:
	xor	edi, edi
.LBB0_586:
	test	r8b, 1
	je	.LBB0_588
# %bb.587:
	vpmovsxwd	ymm0, xmmword ptr [rdx + 2*rdi]
	vpmovsxwd	ymm1, xmmword ptr [rdx + 2*rdi + 16]
	vpmovsxwd	ymm2, xmmword ptr [rdx + 2*rdi + 32]
	vpmovsxwd	ymm3, xmmword ptr [rdx + 2*rdi + 48]
	vmovdqu	ymmword ptr [rcx + 4*rdi], ymm0
	vmovdqu	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovdqu	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovdqu	ymmword ptr [rcx + 4*rdi + 96], ymm3
.LBB0_588:
	cmp	rsi, r9
	je	.LBB0_1031
	.p2align	4, 0x90
.LBB0_589:                              # =>This Inner Loop Header: Depth=1
	movsx	eax, word ptr [rdx + 2*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_589
	jmp	.LBB0_1031
.LBB0_590:
	xor	edi, edi
.LBB0_591:
	test	r8b, 1
	je	.LBB0_593
# %bb.592:
	vmovups	xmm0, xmmword ptr [rdx + 8*rdi]
	vmovups	xmm1, xmmword ptr [rdx + 8*rdi + 32]
	vmovups	xmm2, xmmword ptr [rdx + 8*rdi + 64]
	vmovups	xmm3, xmmword ptr [rdx + 8*rdi + 96]
	vshufps	xmm0, xmm0, xmmword ptr [rdx + 8*rdi + 16], 136 # xmm0 = xmm0[0,2],mem[0,2]
	vshufps	xmm1, xmm1, xmmword ptr [rdx + 8*rdi + 48], 136 # xmm1 = xmm1[0,2],mem[0,2]
	vshufps	xmm2, xmm2, xmmword ptr [rdx + 8*rdi + 80], 136 # xmm2 = xmm2[0,2],mem[0,2]
	vshufps	xmm3, xmm3, xmmword ptr [rdx + 8*rdi + 112], 136 # xmm3 = xmm3[0,2],mem[0,2]
	vmovups	xmmword ptr [rcx + 4*rdi], xmm0
	vmovups	xmmword ptr [rcx + 4*rdi + 16], xmm1
	vmovups	xmmword ptr [rcx + 4*rdi + 32], xmm2
	vmovups	xmmword ptr [rcx + 4*rdi + 48], xmm3
.LBB0_593:
	cmp	rsi, r9
	je	.LBB0_1031
	.p2align	4, 0x90
.LBB0_594:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 8*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_594
	jmp	.LBB0_1031
.LBB0_595:
	xor	edi, edi
.LBB0_596:
	test	r8b, 1
	je	.LBB0_598
# %bb.597:
	vmovdqu	ymm0, ymmword ptr [rdx + 4*rdi]
	vmovdqu	ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vmovdqu	ymm2, ymmword ptr [rdx + 4*rdi + 64]
	vmovdqu	ymm3, ymmword ptr [rdx + 4*rdi + 96]
	vmovdqa	ymm4, ymmword ptr [rip + .LCPI0_11] # ymm4 = [0,1,4,5,8,9,12,13,8,9,12,13,12,13,14,15,16,17,20,21,24,25,28,29,24,25,28,29,28,29,30,31]
	vpshufb	ymm0, ymm0, ymm4
	vpermq	ymm0, ymm0, 232                 # ymm0 = ymm0[0,2,2,3]
	vpshufb	ymm1, ymm1, ymm4
	vpermq	ymm1, ymm1, 232                 # ymm1 = ymm1[0,2,2,3]
	vpshufb	ymm2, ymm2, ymm4
	vpermq	ymm2, ymm2, 232                 # ymm2 = ymm2[0,2,2,3]
	vpshufb	ymm3, ymm3, ymm4
	vpermq	ymm3, ymm3, 232                 # ymm3 = ymm3[0,2,2,3]
	vmovdqu	xmmword ptr [rcx + 2*rdi], xmm0
	vmovdqu	xmmword ptr [rcx + 2*rdi + 16], xmm1
	vmovdqu	xmmword ptr [rcx + 2*rdi + 32], xmm2
	vmovdqu	xmmword ptr [rcx + 2*rdi + 48], xmm3
.LBB0_598:
	cmp	rsi, r9
	je	.LBB0_1031
	.p2align	4, 0x90
.LBB0_599:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 4*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_599
	jmp	.LBB0_1031
.LBB0_600:
	xor	edi, edi
.LBB0_601:
	test	r8b, 1
	je	.LBB0_603
# %bb.602:
	vpxor	xmm0, xmm0, xmm0
	vpblendw	xmm1, xmm0, xmmword ptr [rdx + 8*rdi], 17 # xmm1 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm2, xmm0, xmmword ptr [rdx + 8*rdi + 16], 17 # xmm2 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm3, xmm0, xmmword ptr [rdx + 8*rdi + 32], 17 # xmm3 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm4, xmm0, xmmword ptr [rdx + 8*rdi + 48], 17 # xmm4 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm5, xmm0, xmmword ptr [rdx + 8*rdi + 64], 17 # xmm5 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm6, xmm0, xmmword ptr [rdx + 8*rdi + 80], 17 # xmm6 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm7, xmm0, xmmword ptr [rdx + 8*rdi + 96], 17 # xmm7 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vpblendw	xmm0, xmm0, xmmword ptr [rdx + 8*rdi + 112], 17 # xmm0 = mem[0],xmm0[1,2,3],mem[4],xmm0[5,6,7]
	vinserti128	ymm0, ymm6, xmm0, 1
	vinserti128	ymm5, ymm5, xmm7, 1
	vpackusdw	ymm0, ymm5, ymm0
	vpackusdw	ymm0, ymm0, ymm0
	vinserti128	ymm2, ymm2, xmm4, 1
	vinserti128	ymm1, ymm1, xmm3, 1
	vpackusdw	ymm1, ymm1, ymm2
	vpackusdw	ymm1, ymm1, ymm0
	vpunpcklqdq	ymm0, ymm1, ymm0        # ymm0 = ymm1[0],ymm0[0],ymm1[2],ymm0[2]
	vpermq	ymm0, ymm0, 216                 # ymm0 = ymm0[0,2,1,3]
	vmovdqu	ymmword ptr [rcx + 2*rdi], ymm0
.LBB0_603:
	cmp	rsi, r9
	je	.LBB0_1031
	.p2align	4, 0x90
.LBB0_604:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 8*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_604
	jmp	.LBB0_1031
.LBB0_605:
	xor	edi, edi
.LBB0_606:
	test	r8b, 1
	je	.LBB0_608
# %bb.607:
	vpmovzxdq	ymm0, xmmword ptr [rdx + 4*rdi] # ymm0 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpmovzxdq	ymm1, xmmword ptr [rdx + 4*rdi + 16] # ymm1 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpmovzxdq	ymm2, xmmword ptr [rdx + 4*rdi + 32] # ymm2 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpmovzxdq	ymm3, xmmword ptr [rdx + 4*rdi + 48] # ymm3 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vmovdqu	ymmword ptr [rcx + 8*rdi], ymm0
	vmovdqu	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovdqu	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovdqu	ymmword ptr [rcx + 8*rdi + 96], ymm3
.LBB0_608:
	cmp	rsi, r9
	je	.LBB0_1031
	.p2align	4, 0x90
.LBB0_609:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 4*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_609
	jmp	.LBB0_1031
.LBB0_610:
	xor	edi, edi
.LBB0_611:
	test	r8b, 1
	je	.LBB0_613
# %bb.612:
	vpmovzxwq	ymm0, qword ptr [rdx + 2*rdi] # ymm0 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	vpmovzxwq	ymm1, qword ptr [rdx + 2*rdi + 8] # ymm1 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	vpmovzxwq	ymm2, qword ptr [rdx + 2*rdi + 16] # ymm2 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	vpmovzxwq	ymm3, qword ptr [rdx + 2*rdi + 24] # ymm3 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	vmovdqu	ymmword ptr [rcx + 8*rdi], ymm0
	vmovdqu	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovdqu	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovdqu	ymmword ptr [rcx + 8*rdi + 96], ymm3
.LBB0_613:
	cmp	rsi, r9
	je	.LBB0_1031
	.p2align	4, 0x90
.LBB0_614:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 2*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_614
	jmp	.LBB0_1031
.LBB0_615:
	xor	edi, edi
.LBB0_616:
	test	r8b, 1
	je	.LBB0_618
# %bb.617:
	vpmovsxwq	ymm0, qword ptr [rdx + 2*rdi]
	vpmovsxwq	ymm1, qword ptr [rdx + 2*rdi + 8]
	vpmovsxwq	ymm2, qword ptr [rdx + 2*rdi + 16]
	vpmovsxwq	ymm3, qword ptr [rdx + 2*rdi + 24]
	vmovdqu	ymmword ptr [rcx + 8*rdi], ymm0
	vmovdqu	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovdqu	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovdqu	ymmword ptr [rcx + 8*rdi + 96], ymm3
.LBB0_618:
	cmp	rsi, r9
	je	.LBB0_1031
	.p2align	4, 0x90
.LBB0_619:                              # =>This Inner Loop Header: Depth=1
	movsx	rax, word ptr [rdx + 2*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_619
	jmp	.LBB0_1031
.LBB0_620:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_951
# %bb.621:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_622:                              # =>This Inner Loop Header: Depth=1
	vmovups	ymm0, ymmword ptr [rdx + 8*rdi]
	vmovups	ymm1, ymmword ptr [rdx + 8*rdi + 32]
	vmovups	ymm2, ymmword ptr [rdx + 8*rdi + 64]
	vmovups	ymm3, ymmword ptr [rdx + 8*rdi + 96]
	vmovups	ymmword ptr [rcx + 8*rdi], ymm0
	vmovups	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + 8*rdi + 96], ymm3
	vmovupd	ymm0, ymmword ptr [rdx + 8*rdi + 128]
	vmovupd	ymm1, ymmword ptr [rdx + 8*rdi + 160]
	vmovupd	ymm2, ymmword ptr [rdx + 8*rdi + 192]
	vmovupd	ymm3, ymmword ptr [rdx + 8*rdi + 224]
	vmovupd	ymmword ptr [rcx + 8*rdi + 128], ymm0
	vmovupd	ymmword ptr [rcx + 8*rdi + 160], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 192], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 224], ymm3
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_622
	jmp	.LBB0_952
.LBB0_623:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_959
# %bb.624:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_625:                              # =>This Inner Loop Header: Depth=1
	vpmovsxbd	xmm0, dword ptr [rdx + rdi]
	vpmovsxbd	xmm1, dword ptr [rdx + rdi + 4]
	vpmovsxbd	xmm2, dword ptr [rdx + rdi + 8]
	vpmovsxbd	xmm3, dword ptr [rdx + rdi + 12]
	vcvtdq2pd	ymm0, xmm0
	vcvtdq2pd	ymm1, xmm1
	vcvtdq2pd	ymm2, xmm2
	vcvtdq2pd	ymm3, xmm3
	vmovups	ymmword ptr [rcx + 8*rdi], ymm0
	vmovups	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + 8*rdi + 96], ymm3
	vpmovsxbd	xmm0, dword ptr [rdx + rdi + 16]
	vpmovsxbd	xmm1, dword ptr [rdx + rdi + 20]
	vpmovsxbd	xmm2, dword ptr [rdx + rdi + 24]
	vpmovsxbd	xmm3, dword ptr [rdx + rdi + 28]
	vcvtdq2pd	ymm0, xmm0
	vcvtdq2pd	ymm1, xmm1
	vcvtdq2pd	ymm2, xmm2
	vcvtdq2pd	ymm3, xmm3
	vmovupd	ymmword ptr [rcx + 8*rdi + 128], ymm0
	vmovupd	ymmword ptr [rcx + 8*rdi + 160], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 192], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 224], ymm3
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_625
	jmp	.LBB0_960
.LBB0_626:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_967
# %bb.627:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_628:                              # =>This Inner Loop Header: Depth=1
	vpmovzxbd	xmm0, dword ptr [rdx + rdi] # xmm0 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	vpmovzxbd	xmm1, dword ptr [rdx + rdi + 4] # xmm1 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	vpmovzxbd	xmm2, dword ptr [rdx + rdi + 8] # xmm2 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	vpmovzxbd	xmm3, dword ptr [rdx + rdi + 12] # xmm3 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	vcvtdq2pd	ymm0, xmm0
	vcvtdq2pd	ymm1, xmm1
	vcvtdq2pd	ymm2, xmm2
	vcvtdq2pd	ymm3, xmm3
	vmovups	ymmword ptr [rcx + 8*rdi], ymm0
	vmovups	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + 8*rdi + 96], ymm3
	vpmovzxbd	xmm0, dword ptr [rdx + rdi + 16] # xmm0 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	vpmovzxbd	xmm1, dword ptr [rdx + rdi + 20] # xmm1 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	vpmovzxbd	xmm2, dword ptr [rdx + rdi + 24] # xmm2 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	vpmovzxbd	xmm3, dword ptr [rdx + rdi + 28] # xmm3 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	vcvtdq2pd	ymm0, xmm0
	vcvtdq2pd	ymm1, xmm1
	vcvtdq2pd	ymm2, xmm2
	vcvtdq2pd	ymm3, xmm3
	vmovupd	ymmword ptr [rcx + 8*rdi + 128], ymm0
	vmovupd	ymmword ptr [rcx + 8*rdi + 160], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 192], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 224], ymm3
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_628
	jmp	.LBB0_968
.LBB0_629:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_975
# %bb.630:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_631:                              # =>This Inner Loop Header: Depth=1
	vcvttpd2dq	xmm0, ymmword ptr [rdx + 8*rdi]
	vpackssdw	xmm0, xmm0, xmm0
	vcvttpd2dq	xmm1, ymmword ptr [rdx + 8*rdi + 32]
	vpacksswb	xmm0, xmm0, xmm0
	vpackssdw	xmm1, xmm1, xmm1
	vpacksswb	xmm1, xmm1, xmm1
	vpunpckldq	xmm0, xmm0, xmm1        # xmm0 = xmm0[0],xmm1[0],xmm0[1],xmm1[1]
	vcvttpd2dq	xmm1, ymmword ptr [rdx + 8*rdi + 64]
	vpackssdw	xmm1, xmm1, xmm1
	vpacksswb	xmm1, xmm1, xmm1
	vcvttpd2dq	xmm2, ymmword ptr [rdx + 8*rdi + 96]
	vpackssdw	xmm2, xmm2, xmm2
	vpacksswb	xmm2, xmm2, xmm2
	vpunpckldq	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0],xmm1[1],xmm2[1]
	vpunpcklqdq	xmm0, xmm0, xmm1        # xmm0 = xmm0[0],xmm1[0]
	vmovdqu	xmmword ptr [rcx + rdi], xmm0
	vcvttpd2dq	xmm0, ymmword ptr [rdx + 8*rdi + 128]
	vcvttpd2dq	xmm1, ymmword ptr [rdx + 8*rdi + 160]
	vpackssdw	xmm0, xmm0, xmm0
	vpacksswb	xmm0, xmm0, xmm0
	vpackssdw	xmm1, xmm1, xmm1
	vpacksswb	xmm1, xmm1, xmm1
	vpunpckldq	xmm0, xmm0, xmm1        # xmm0 = xmm0[0],xmm1[0],xmm0[1],xmm1[1]
	vcvttpd2dq	xmm1, ymmword ptr [rdx + 8*rdi + 192]
	vpackssdw	xmm1, xmm1, xmm1
	vcvttpd2dq	xmm2, ymmword ptr [rdx + 8*rdi + 224]
	vpacksswb	xmm1, xmm1, xmm1
	vpackssdw	xmm2, xmm2, xmm2
	vpacksswb	xmm2, xmm2, xmm2
	vpunpckldq	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0],xmm1[1],xmm2[1]
	vpunpcklqdq	xmm0, xmm0, xmm1        # xmm0 = xmm0[0],xmm1[0]
	vmovdqu	xmmword ptr [rcx + rdi + 16], xmm0
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_631
	jmp	.LBB0_976
.LBB0_632:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB0_983
# %bb.633:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_634:                              # =>This Inner Loop Header: Depth=1
	vcvttps2dq	ymm0, ymmword ptr [rdx + 4*rdi]
	vextracti128	xmm1, ymm0, 1
	vcvttps2dq	ymm2, ymmword ptr [rdx + 4*rdi + 32]
	vpackssdw	xmm0, xmm0, xmm1
	vextracti128	xmm1, ymm2, 1
	vcvttps2dq	ymm3, ymmword ptr [rdx + 4*rdi + 64]
	vpackssdw	xmm1, xmm2, xmm1
	vextracti128	xmm2, ymm3, 1
	vcvttps2dq	ymm4, ymmword ptr [rdx + 4*rdi + 96]
	vpackssdw	xmm2, xmm3, xmm2
	vextracti128	xmm3, ymm4, 1
	vpackssdw	xmm3, xmm4, xmm3
	vinserti128	ymm2, ymm2, xmm3, 1
	vpacksswb	ymm2, ymm2, ymm0
	vinserti128	ymm0, ymm0, xmm1, 1
	vpacksswb	ymm0, ymm0, ymm0
	vpunpcklqdq	ymm0, ymm0, ymm2        # ymm0 = ymm0[0],ymm2[0],ymm0[2],ymm2[2]
	vpermq	ymm0, ymm0, 216                 # ymm0 = ymm0[0,2,1,3]
	vmovdqu	ymmword ptr [rcx + rdi], ymm0
	vcvttps2dq	ymm0, ymmword ptr [rdx + 4*rdi + 128]
	vextracti128	xmm1, ymm0, 1
	vcvttps2dq	ymm2, ymmword ptr [rdx + 4*rdi + 160]
	vpackssdw	xmm0, xmm0, xmm1
	vextracti128	xmm1, ymm2, 1
	vcvttps2dq	ymm3, ymmword ptr [rdx + 4*rdi + 192]
	vpackssdw	xmm1, xmm2, xmm1
	vextracti128	xmm2, ymm3, 1
	vcvttps2dq	ymm4, ymmword ptr [rdx + 4*rdi + 224]
	vpackssdw	xmm2, xmm3, xmm2
	vextracti128	xmm3, ymm4, 1
	vpackssdw	xmm3, xmm4, xmm3
	vinserti128	ymm2, ymm2, xmm3, 1
	vpacksswb	ymm2, ymm2, ymm0
	vinserti128	ymm0, ymm0, xmm1, 1
	vpacksswb	ymm0, ymm0, ymm0
	vpunpcklqdq	ymm0, ymm0, ymm2        # ymm0 = ymm0[0],ymm2[0],ymm0[2],ymm2[2]
	vpermq	ymm0, ymm0, 216                 # ymm0 = ymm0[0,2,1,3]
	vmovdqu	ymmword ptr [rcx + rdi + 32], ymm0
	add	rdi, 64
	add	rax, 2
	jne	.LBB0_634
	jmp	.LBB0_984
.LBB0_651:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB0_991
# %bb.652:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_653:                              # =>This Inner Loop Header: Depth=1
	vmovups	ymm0, ymmword ptr [rdx + 4*rdi]
	vmovups	ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vmovups	ymm2, ymmword ptr [rdx + 4*rdi + 64]
	vmovups	ymm3, ymmword ptr [rdx + 4*rdi + 96]
	vmovups	ymmword ptr [rcx + 4*rdi], ymm0
	vmovups	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + 4*rdi + 96], ymm3
	vmovupd	ymm0, ymmword ptr [rdx + 4*rdi + 128]
	vmovupd	ymm1, ymmword ptr [rdx + 4*rdi + 160]
	vmovupd	ymm2, ymmword ptr [rdx + 4*rdi + 192]
	vmovupd	ymm3, ymmword ptr [rdx + 4*rdi + 224]
	vmovupd	ymmword ptr [rcx + 4*rdi + 128], ymm0
	vmovupd	ymmword ptr [rcx + 4*rdi + 160], ymm1
	vmovupd	ymmword ptr [rcx + 4*rdi + 192], ymm2
	vmovupd	ymmword ptr [rcx + 4*rdi + 224], ymm3
	add	rdi, 64
	add	rax, 2
	jne	.LBB0_653
	jmp	.LBB0_992
.LBB0_654:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB0_999
# %bb.655:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_656:                              # =>This Inner Loop Header: Depth=1
	vpmovsxbd	ymm0, qword ptr [rdx + rdi]
	vpmovsxbd	ymm1, qword ptr [rdx + rdi + 8]
	vpmovsxbd	ymm2, qword ptr [rdx + rdi + 16]
	vpmovsxbd	ymm3, qword ptr [rdx + rdi + 24]
	vcvtdq2ps	ymm0, ymm0
	vcvtdq2ps	ymm1, ymm1
	vcvtdq2ps	ymm2, ymm2
	vcvtdq2ps	ymm3, ymm3
	vmovups	ymmword ptr [rcx + 4*rdi], ymm0
	vmovups	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + 4*rdi + 96], ymm3
	vpmovsxbd	ymm0, qword ptr [rdx + rdi + 32]
	vpmovsxbd	ymm1, qword ptr [rdx + rdi + 40]
	vpmovsxbd	ymm2, qword ptr [rdx + rdi + 48]
	vpmovsxbd	ymm3, qword ptr [rdx + rdi + 56]
	vcvtdq2ps	ymm0, ymm0
	vcvtdq2ps	ymm1, ymm1
	vcvtdq2ps	ymm2, ymm2
	vcvtdq2ps	ymm3, ymm3
	vmovups	ymmword ptr [rcx + 4*rdi + 128], ymm0
	vmovups	ymmword ptr [rcx + 4*rdi + 160], ymm1
	vmovups	ymmword ptr [rcx + 4*rdi + 192], ymm2
	vmovups	ymmword ptr [rcx + 4*rdi + 224], ymm3
	add	rdi, 64
	add	rax, 2
	jne	.LBB0_656
	jmp	.LBB0_1000
.LBB0_667:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB0_1007
# %bb.668:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_669:                              # =>This Inner Loop Header: Depth=1
	vpmovzxbd	ymm0, qword ptr [rdx + rdi] # ymm0 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero,mem[4],zero,zero,zero,mem[5],zero,zero,zero,mem[6],zero,zero,zero,mem[7],zero,zero,zero
	vpmovzxbd	ymm1, qword ptr [rdx + rdi + 8] # ymm1 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero,mem[4],zero,zero,zero,mem[5],zero,zero,zero,mem[6],zero,zero,zero,mem[7],zero,zero,zero
	vpmovzxbd	ymm2, qword ptr [rdx + rdi + 16] # ymm2 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero,mem[4],zero,zero,zero,mem[5],zero,zero,zero,mem[6],zero,zero,zero,mem[7],zero,zero,zero
	vpmovzxbd	ymm3, qword ptr [rdx + rdi + 24] # ymm3 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero,mem[4],zero,zero,zero,mem[5],zero,zero,zero,mem[6],zero,zero,zero,mem[7],zero,zero,zero
	vcvtdq2ps	ymm0, ymm0
	vcvtdq2ps	ymm1, ymm1
	vcvtdq2ps	ymm2, ymm2
	vcvtdq2ps	ymm3, ymm3
	vmovups	ymmword ptr [rcx + 4*rdi], ymm0
	vmovups	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + 4*rdi + 96], ymm3
	vpmovzxbd	ymm0, qword ptr [rdx + rdi + 32] # ymm0 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero,mem[4],zero,zero,zero,mem[5],zero,zero,zero,mem[6],zero,zero,zero,mem[7],zero,zero,zero
	vpmovzxbd	ymm1, qword ptr [rdx + rdi + 40] # ymm1 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero,mem[4],zero,zero,zero,mem[5],zero,zero,zero,mem[6],zero,zero,zero,mem[7],zero,zero,zero
	vpmovzxbd	ymm2, qword ptr [rdx + rdi + 48] # ymm2 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero,mem[4],zero,zero,zero,mem[5],zero,zero,zero,mem[6],zero,zero,zero,mem[7],zero,zero,zero
	vpmovzxbd	ymm3, qword ptr [rdx + rdi + 56] # ymm3 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero,mem[4],zero,zero,zero,mem[5],zero,zero,zero,mem[6],zero,zero,zero,mem[7],zero,zero,zero
	vcvtdq2ps	ymm0, ymm0
	vcvtdq2ps	ymm1, ymm1
	vcvtdq2ps	ymm2, ymm2
	vcvtdq2ps	ymm3, ymm3
	vmovups	ymmword ptr [rcx + 4*rdi + 128], ymm0
	vmovups	ymmword ptr [rcx + 4*rdi + 160], ymm1
	vmovups	ymmword ptr [rcx + 4*rdi + 192], ymm2
	vmovups	ymmword ptr [rcx + 4*rdi + 224], ymm3
	add	rdi, 64
	add	rax, 2
	jne	.LBB0_669
	jmp	.LBB0_1008
.LBB0_670:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_1015
# %bb.671:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_672:                              # =>This Inner Loop Header: Depth=1
	vcvttpd2dq	xmm0, ymmword ptr [rdx + 8*rdi]
	vpackusdw	xmm0, xmm0, xmm0
	vcvttpd2dq	xmm1, ymmword ptr [rdx + 8*rdi + 32]
	vpackuswb	xmm0, xmm0, xmm0
	vpackusdw	xmm1, xmm1, xmm1
	vpackuswb	xmm1, xmm1, xmm1
	vpunpckldq	xmm0, xmm0, xmm1        # xmm0 = xmm0[0],xmm1[0],xmm0[1],xmm1[1]
	vcvttpd2dq	xmm1, ymmword ptr [rdx + 8*rdi + 64]
	vpackusdw	xmm1, xmm1, xmm1
	vpackuswb	xmm1, xmm1, xmm1
	vcvttpd2dq	xmm2, ymmword ptr [rdx + 8*rdi + 96]
	vpackusdw	xmm2, xmm2, xmm2
	vpackuswb	xmm2, xmm2, xmm2
	vpunpckldq	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0],xmm1[1],xmm2[1]
	vpunpcklqdq	xmm0, xmm0, xmm1        # xmm0 = xmm0[0],xmm1[0]
	vmovdqu	xmmword ptr [rcx + rdi], xmm0
	vcvttpd2dq	xmm0, ymmword ptr [rdx + 8*rdi + 128]
	vcvttpd2dq	xmm1, ymmword ptr [rdx + 8*rdi + 160]
	vpackusdw	xmm0, xmm0, xmm0
	vpackuswb	xmm0, xmm0, xmm0
	vpackusdw	xmm1, xmm1, xmm1
	vpackuswb	xmm1, xmm1, xmm1
	vpunpckldq	xmm0, xmm0, xmm1        # xmm0 = xmm0[0],xmm1[0],xmm0[1],xmm1[1]
	vcvttpd2dq	xmm1, ymmword ptr [rdx + 8*rdi + 192]
	vpackusdw	xmm1, xmm1, xmm1
	vcvttpd2dq	xmm2, ymmword ptr [rdx + 8*rdi + 224]
	vpackuswb	xmm1, xmm1, xmm1
	vpackusdw	xmm2, xmm2, xmm2
	vpackuswb	xmm2, xmm2, xmm2
	vpunpckldq	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0],xmm1[1],xmm2[1]
	vpunpcklqdq	xmm0, xmm0, xmm1        # xmm0 = xmm0[0],xmm1[0]
	vmovdqu	xmmword ptr [rcx + rdi + 16], xmm0
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_672
	jmp	.LBB0_1016
.LBB0_673:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	r8, rax
	shr	r8, 5
	add	r8, 1
	test	rax, rax
	je	.LBB0_1023
# %bb.674:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_675:                              # =>This Inner Loop Header: Depth=1
	vcvttps2dq	ymm0, ymmword ptr [rdx + 4*rdi]
	vextracti128	xmm1, ymm0, 1
	vcvttps2dq	ymm2, ymmword ptr [rdx + 4*rdi + 32]
	vpackssdw	xmm0, xmm0, xmm1
	vextracti128	xmm1, ymm2, 1
	vcvttps2dq	ymm3, ymmword ptr [rdx + 4*rdi + 64]
	vpackssdw	xmm1, xmm2, xmm1
	vextracti128	xmm2, ymm3, 1
	vcvttps2dq	ymm4, ymmword ptr [rdx + 4*rdi + 96]
	vpackssdw	xmm2, xmm3, xmm2
	vextracti128	xmm3, ymm4, 1
	vpackssdw	xmm3, xmm4, xmm3
	vinserti128	ymm2, ymm2, xmm3, 1
	vpackuswb	ymm2, ymm2, ymm0
	vinserti128	ymm0, ymm0, xmm1, 1
	vpackuswb	ymm0, ymm0, ymm0
	vpunpcklqdq	ymm0, ymm0, ymm2        # ymm0 = ymm0[0],ymm2[0],ymm0[2],ymm2[2]
	vpermq	ymm0, ymm0, 216                 # ymm0 = ymm0[0,2,1,3]
	vmovdqu	ymmword ptr [rcx + rdi], ymm0
	vcvttps2dq	ymm0, ymmword ptr [rdx + 4*rdi + 128]
	vextracti128	xmm1, ymm0, 1
	vcvttps2dq	ymm2, ymmword ptr [rdx + 4*rdi + 160]
	vpackssdw	xmm0, xmm0, xmm1
	vextracti128	xmm1, ymm2, 1
	vcvttps2dq	ymm3, ymmword ptr [rdx + 4*rdi + 192]
	vpackssdw	xmm1, xmm2, xmm1
	vextracti128	xmm2, ymm3, 1
	vcvttps2dq	ymm4, ymmword ptr [rdx + 4*rdi + 224]
	vpackssdw	xmm2, xmm3, xmm2
	vextracti128	xmm3, ymm4, 1
	vpackssdw	xmm3, xmm4, xmm3
	vinserti128	ymm2, ymm2, xmm3, 1
	vpackuswb	ymm2, ymm2, ymm0
	vinserti128	ymm0, ymm0, xmm1, 1
	vpackuswb	ymm0, ymm0, ymm0
	vpunpcklqdq	ymm0, ymm0, ymm2        # ymm0 = ymm0[0],ymm2[0],ymm0[2],ymm2[2]
	vpermq	ymm0, ymm0, 216                 # ymm0 = ymm0[0,2,1,3]
	vmovdqu	ymmword ptr [rcx + rdi + 32], ymm0
	add	rdi, 64
	add	rax, 2
	jne	.LBB0_675
	jmp	.LBB0_1024
.LBB0_635:
	and	r10, -4
	neg	r10
	xor	eax, eax
	vmovsd	xmm0, qword ptr [rip + .LCPI0_0] # xmm0 = mem[0],zero
.LBB0_636:                              # =>This Inner Loop Header: Depth=1
	vmovsd	xmm1, qword ptr [rdx + 8*rax + 8] # xmm1 = mem[0],zero
	vsubsd	xmm2, xmm1, xmm0
	vcvttsd2si	rbx, xmm2
	vmovsd	xmm2, qword ptr [rdx + 8*rax]   # xmm2 = mem[0],zero
	xor	rbx, r11
	vcvttsd2si	rsi, xmm1
	vucomisd	xmm1, xmm0
	cmovae	rsi, rbx
	vsubsd	xmm1, xmm2, xmm0
	vcvttsd2si	rbx, xmm1
	xor	rbx, r11
	vcvttsd2si	rdi, xmm2
	vucomisd	xmm2, xmm0
	vmovq	xmm1, rsi
	cmovae	rdi, rbx
	vmovq	xmm2, rdi
	vmovsd	xmm3, qword ptr [rdx + 8*rax + 24] # xmm3 = mem[0],zero
	vsubsd	xmm4, xmm3, xmm0
	vcvttsd2si	rsi, xmm4
	vpunpcklqdq	xmm1, xmm2, xmm1        # xmm1 = xmm2[0],xmm1[0]
	xor	rsi, r11
	vcvttsd2si	rdi, xmm3
	vucomisd	xmm3, xmm0
	cmovae	rdi, rsi
	vmovsd	xmm2, qword ptr [rdx + 8*rax + 16] # xmm2 = mem[0],zero
	vsubsd	xmm3, xmm2, xmm0
	vcvttsd2si	rsi, xmm3
	vmovq	xmm3, rdi
	xor	rsi, r11
	vcvttsd2si	rdi, xmm2
	vucomisd	xmm2, xmm0
	cmovae	rdi, rsi
	vmovq	xmm2, rdi
	vpunpcklqdq	xmm2, xmm2, xmm3        # xmm2 = xmm2[0],xmm3[0]
	vmovdqu	xmmword ptr [rcx + 8*rax + 16], xmm2
	vmovdqu	xmmword ptr [rcx + 8*rax], xmm1
	vmovsd	xmm1, qword ptr [rdx + 8*rax + 40] # xmm1 = mem[0],zero
	vsubsd	xmm2, xmm1, xmm0
	vcvttsd2si	rsi, xmm2
	vmovsd	xmm2, qword ptr [rdx + 8*rax + 32] # xmm2 = mem[0],zero
	xor	rsi, r11
	vcvttsd2si	rdi, xmm1
	vucomisd	xmm1, xmm0
	cmovae	rdi, rsi
	vsubsd	xmm1, xmm2, xmm0
	vcvttsd2si	rsi, xmm1
	xor	rsi, r11
	vcvttsd2si	rbx, xmm2
	vucomisd	xmm2, xmm0
	vmovq	xmm1, rdi
	cmovae	rbx, rsi
	vmovq	xmm2, rbx
	vmovsd	xmm3, qword ptr [rdx + 8*rax + 56] # xmm3 = mem[0],zero
	vsubsd	xmm4, xmm3, xmm0
	vcvttsd2si	rsi, xmm4
	vpunpcklqdq	xmm1, xmm2, xmm1        # xmm1 = xmm2[0],xmm1[0]
	xor	rsi, r11
	vcvttsd2si	rdi, xmm3
	vucomisd	xmm3, xmm0
	cmovae	rdi, rsi
	vmovsd	xmm2, qword ptr [rdx + 8*rax + 48] # xmm2 = mem[0],zero
	vsubsd	xmm3, xmm2, xmm0
	vcvttsd2si	rsi, xmm3
	vmovq	xmm3, rdi
	xor	rsi, r11
	vcvttsd2si	rdi, xmm2
	vucomisd	xmm2, xmm0
	cmovae	rdi, rsi
	vmovq	xmm2, rdi
	vpunpcklqdq	xmm2, xmm2, xmm3        # xmm2 = xmm2[0],xmm3[0]
	vmovdqu	xmmword ptr [rcx + 8*rax + 48], xmm2
	vmovdqu	xmmword ptr [rcx + 8*rax + 32], xmm1
	vmovsd	xmm1, qword ptr [rdx + 8*rax + 72] # xmm1 = mem[0],zero
	vsubsd	xmm2, xmm1, xmm0
	vcvttsd2si	rsi, xmm2
	vmovsd	xmm2, qword ptr [rdx + 8*rax + 64] # xmm2 = mem[0],zero
	xor	rsi, r11
	vcvttsd2si	rdi, xmm1
	vucomisd	xmm1, xmm0
	cmovae	rdi, rsi
	vsubsd	xmm1, xmm2, xmm0
	vcvttsd2si	rsi, xmm1
	xor	rsi, r11
	vcvttsd2si	rbx, xmm2
	vucomisd	xmm2, xmm0
	vmovq	xmm1, rdi
	cmovae	rbx, rsi
	vmovq	xmm2, rbx
	vmovsd	xmm3, qword ptr [rdx + 8*rax + 88] # xmm3 = mem[0],zero
	vsubsd	xmm4, xmm3, xmm0
	vcvttsd2si	rsi, xmm4
	vpunpcklqdq	xmm1, xmm2, xmm1        # xmm1 = xmm2[0],xmm1[0]
	xor	rsi, r11
	vcvttsd2si	rdi, xmm3
	vucomisd	xmm3, xmm0
	cmovae	rdi, rsi
	vmovsd	xmm2, qword ptr [rdx + 8*rax + 80] # xmm2 = mem[0],zero
	vsubsd	xmm3, xmm2, xmm0
	vcvttsd2si	rsi, xmm3
	vmovq	xmm3, rdi
	xor	rsi, r11
	vcvttsd2si	rdi, xmm2
	vucomisd	xmm2, xmm0
	cmovae	rdi, rsi
	vmovq	xmm2, rdi
	vpunpcklqdq	xmm2, xmm2, xmm3        # xmm2 = xmm2[0],xmm3[0]
	vmovdqu	xmmword ptr [rcx + 8*rax + 80], xmm2
	vmovdqu	xmmword ptr [rcx + 8*rax + 64], xmm1
	vmovsd	xmm1, qword ptr [rdx + 8*rax + 104] # xmm1 = mem[0],zero
	vsubsd	xmm2, xmm1, xmm0
	vcvttsd2si	rsi, xmm2
	xor	rsi, r11
	vcvttsd2si	rdi, xmm1
	vucomisd	xmm1, xmm0
	cmovae	rdi, rsi
	vmovsd	xmm1, qword ptr [rdx + 8*rax + 96] # xmm1 = mem[0],zero
	vsubsd	xmm2, xmm1, xmm0
	vcvttsd2si	rsi, xmm2
	xor	rsi, r11
	vcvttsd2si	rbx, xmm1
	vucomisd	xmm1, xmm0
	cmovae	rbx, rsi
	vmovq	xmm1, rdi
	vmovq	xmm2, rbx
	vpunpcklqdq	xmm1, xmm2, xmm1        # xmm1 = xmm2[0],xmm1[0]
	vmovsd	xmm2, qword ptr [rdx + 8*rax + 120] # xmm2 = mem[0],zero
	vsubsd	xmm3, xmm2, xmm0
	vcvttsd2si	rsi, xmm3
	xor	rsi, r11
	vcvttsd2si	rdi, xmm2
	vucomisd	xmm2, xmm0
	cmovae	rdi, rsi
	vmovq	xmm2, rdi
	vmovsd	xmm3, qword ptr [rdx + 8*rax + 112] # xmm3 = mem[0],zero
	vsubsd	xmm4, xmm3, xmm0
	vcvttsd2si	rsi, xmm4
	xor	rsi, r11
	vcvttsd2si	rdi, xmm3
	vucomisd	xmm3, xmm0
	cmovae	rdi, rsi
	vmovq	xmm3, rdi
	vpunpcklqdq	xmm2, xmm3, xmm2        # xmm2 = xmm3[0],xmm2[0]
	vmovdqu	xmmword ptr [rcx + 8*rax + 112], xmm2
	vmovdqu	xmmword ptr [rcx + 8*rax + 96], xmm1
	add	rax, 16
	add	r10, 4
	jne	.LBB0_636
.LBB0_637:
	test	r8, r8
	je	.LBB0_640
# %bb.638:
	shl	rax, 3
	neg	r8
	vmovsd	xmm0, qword ptr [rip + .LCPI0_0] # xmm0 = mem[0],zero
.LBB0_639:                              # =>This Inner Loop Header: Depth=1
	vmovsd	xmm1, qword ptr [rdx + rax + 8] # xmm1 = mem[0],zero
	vsubsd	xmm2, xmm1, xmm0
	vcvttsd2si	rsi, xmm2
	xor	rsi, r11
	vcvttsd2si	rdi, xmm1
	vucomisd	xmm1, xmm0
	cmovae	rdi, rsi
	vmovsd	xmm1, qword ptr [rdx + rax]     # xmm1 = mem[0],zero
	vsubsd	xmm2, xmm1, xmm0
	vcvttsd2si	rsi, xmm2
	xor	rsi, r11
	vcvttsd2si	rbx, xmm1
	vucomisd	xmm1, xmm0
	cmovae	rbx, rsi
	vmovq	xmm1, rdi
	vmovq	xmm2, rbx
	vpunpcklqdq	xmm1, xmm2, xmm1        # xmm1 = xmm2[0],xmm1[0]
	vmovsd	xmm2, qword ptr [rdx + rax + 24] # xmm2 = mem[0],zero
	vsubsd	xmm3, xmm2, xmm0
	vcvttsd2si	rsi, xmm3
	xor	rsi, r11
	vcvttsd2si	rdi, xmm2
	vucomisd	xmm2, xmm0
	cmovae	rdi, rsi
	vmovq	xmm2, rdi
	vmovsd	xmm3, qword ptr [rdx + rax + 16] # xmm3 = mem[0],zero
	vsubsd	xmm4, xmm3, xmm0
	vcvttsd2si	rsi, xmm4
	xor	rsi, r11
	vcvttsd2si	rdi, xmm3
	vucomisd	xmm3, xmm0
	cmovae	rdi, rsi
	vmovq	xmm3, rdi
	vpunpcklqdq	xmm2, xmm3, xmm2        # xmm2 = xmm3[0],xmm2[0]
	vmovdqu	xmmword ptr [rcx + rax + 16], xmm2
	vmovdqu	xmmword ptr [rcx + rax], xmm1
	add	rax, 32
	inc	r8
	jne	.LBB0_639
.LBB0_640:
	cmp	r14, r9
	je	.LBB0_1031
.LBB0_641:
	vmovsd	xmm0, qword ptr [rip + .LCPI0_0] # xmm0 = mem[0],zero
.LBB0_642:                              # =>This Inner Loop Header: Depth=1
	vmovsd	xmm1, qword ptr [rdx + 8*r14]   # xmm1 = mem[0],zero
	vsubsd	xmm2, xmm1, xmm0
	vcvttsd2si	rax, xmm2
	xor	rax, r11
	vcvttsd2si	rsi, xmm1
	vucomisd	xmm0, xmm1
	cmovbe	rsi, rax
	mov	qword ptr [rcx + 8*r14], rsi
	add	r14, 1
	cmp	r9, r14
	jne	.LBB0_642
	jmp	.LBB0_1031
.LBB0_643:
	and	r10, -4
	neg	r10
	xor	eax, eax
	vmovss	xmm0, dword ptr [rip + .LCPI0_1] # xmm0 = mem[0],zero,zero,zero
	movabs	r11, -9223372036854775808
.LBB0_644:                              # =>This Inner Loop Header: Depth=1
	vmovss	xmm1, dword ptr [rdx + 4*rax + 4] # xmm1 = mem[0],zero,zero,zero
	vsubss	xmm2, xmm1, xmm0
	vcvttss2si	rdi, xmm2
	vmovss	xmm2, dword ptr [rdx + 4*rax]   # xmm2 = mem[0],zero,zero,zero
	xor	rdi, r11
	vcvttss2si	rbx, xmm1
	vucomiss	xmm1, xmm0
	cmovae	rbx, rdi
	vsubss	xmm1, xmm2, xmm0
	vcvttss2si	rdi, xmm1
	xor	rdi, r11
	vcvttss2si	rsi, xmm2
	vucomiss	xmm2, xmm0
	vmovq	xmm1, rbx
	cmovae	rsi, rdi
	vmovq	xmm2, rsi
	vmovss	xmm3, dword ptr [rdx + 4*rax + 12] # xmm3 = mem[0],zero,zero,zero
	vsubss	xmm4, xmm3, xmm0
	vcvttss2si	rsi, xmm4
	vpunpcklqdq	xmm1, xmm2, xmm1        # xmm1 = xmm2[0],xmm1[0]
	xor	rsi, r11
	vcvttss2si	rdi, xmm3
	vucomiss	xmm3, xmm0
	cmovae	rdi, rsi
	vmovss	xmm2, dword ptr [rdx + 4*rax + 8] # xmm2 = mem[0],zero,zero,zero
	vsubss	xmm3, xmm2, xmm0
	vcvttss2si	rsi, xmm3
	vmovq	xmm3, rdi
	xor	rsi, r11
	vcvttss2si	rdi, xmm2
	vucomiss	xmm2, xmm0
	cmovae	rdi, rsi
	vmovq	xmm2, rdi
	vpunpcklqdq	xmm2, xmm2, xmm3        # xmm2 = xmm2[0],xmm3[0]
	vmovdqu	xmmword ptr [rcx + 8*rax + 16], xmm2
	vmovdqu	xmmword ptr [rcx + 8*rax], xmm1
	vmovss	xmm1, dword ptr [rdx + 4*rax + 20] # xmm1 = mem[0],zero,zero,zero
	vsubss	xmm2, xmm1, xmm0
	vcvttss2si	rsi, xmm2
	vmovss	xmm2, dword ptr [rdx + 4*rax + 16] # xmm2 = mem[0],zero,zero,zero
	xor	rsi, r11
	vcvttss2si	rdi, xmm1
	vucomiss	xmm1, xmm0
	cmovae	rdi, rsi
	vsubss	xmm1, xmm2, xmm0
	vcvttss2si	rsi, xmm1
	xor	rsi, r11
	vcvttss2si	rbx, xmm2
	vucomiss	xmm2, xmm0
	vmovq	xmm1, rdi
	cmovae	rbx, rsi
	vmovq	xmm2, rbx
	vmovss	xmm3, dword ptr [rdx + 4*rax + 28] # xmm3 = mem[0],zero,zero,zero
	vsubss	xmm4, xmm3, xmm0
	vcvttss2si	rsi, xmm4
	vpunpcklqdq	xmm1, xmm2, xmm1        # xmm1 = xmm2[0],xmm1[0]
	xor	rsi, r11
	vcvttss2si	rdi, xmm3
	vucomiss	xmm3, xmm0
	cmovae	rdi, rsi
	vmovss	xmm2, dword ptr [rdx + 4*rax + 24] # xmm2 = mem[0],zero,zero,zero
	vsubss	xmm3, xmm2, xmm0
	vcvttss2si	rsi, xmm3
	vmovq	xmm3, rdi
	xor	rsi, r11
	vcvttss2si	rdi, xmm2
	vucomiss	xmm2, xmm0
	cmovae	rdi, rsi
	vmovq	xmm2, rdi
	vpunpcklqdq	xmm2, xmm2, xmm3        # xmm2 = xmm2[0],xmm3[0]
	vmovdqu	xmmword ptr [rcx + 8*rax + 48], xmm2
	vmovdqu	xmmword ptr [rcx + 8*rax + 32], xmm1
	vmovss	xmm1, dword ptr [rdx + 4*rax + 36] # xmm1 = mem[0],zero,zero,zero
	vsubss	xmm2, xmm1, xmm0
	vcvttss2si	rsi, xmm2
	vmovss	xmm2, dword ptr [rdx + 4*rax + 32] # xmm2 = mem[0],zero,zero,zero
	xor	rsi, r11
	vcvttss2si	rdi, xmm1
	vucomiss	xmm1, xmm0
	cmovae	rdi, rsi
	vsubss	xmm1, xmm2, xmm0
	vcvttss2si	rsi, xmm1
	xor	rsi, r11
	vcvttss2si	rbx, xmm2
	vucomiss	xmm2, xmm0
	vmovq	xmm1, rdi
	cmovae	rbx, rsi
	vmovq	xmm2, rbx
	vmovss	xmm3, dword ptr [rdx + 4*rax + 44] # xmm3 = mem[0],zero,zero,zero
	vsubss	xmm4, xmm3, xmm0
	vcvttss2si	rsi, xmm4
	vpunpcklqdq	xmm1, xmm2, xmm1        # xmm1 = xmm2[0],xmm1[0]
	xor	rsi, r11
	vcvttss2si	rdi, xmm3
	vucomiss	xmm3, xmm0
	cmovae	rdi, rsi
	vmovss	xmm2, dword ptr [rdx + 4*rax + 40] # xmm2 = mem[0],zero,zero,zero
	vsubss	xmm3, xmm2, xmm0
	vcvttss2si	rsi, xmm3
	vmovq	xmm3, rdi
	xor	rsi, r11
	vcvttss2si	rdi, xmm2
	vucomiss	xmm2, xmm0
	cmovae	rdi, rsi
	vmovq	xmm2, rdi
	vpunpcklqdq	xmm2, xmm2, xmm3        # xmm2 = xmm2[0],xmm3[0]
	vmovdqu	xmmword ptr [rcx + 8*rax + 80], xmm2
	vmovdqu	xmmword ptr [rcx + 8*rax + 64], xmm1
	vmovss	xmm1, dword ptr [rdx + 4*rax + 52] # xmm1 = mem[0],zero,zero,zero
	vsubss	xmm2, xmm1, xmm0
	vcvttss2si	rsi, xmm2
	xor	rsi, r11
	vcvttss2si	rdi, xmm1
	vucomiss	xmm1, xmm0
	cmovae	rdi, rsi
	vmovss	xmm1, dword ptr [rdx + 4*rax + 48] # xmm1 = mem[0],zero,zero,zero
	vsubss	xmm2, xmm1, xmm0
	vcvttss2si	rsi, xmm2
	xor	rsi, r11
	vcvttss2si	rbx, xmm1
	vucomiss	xmm1, xmm0
	cmovae	rbx, rsi
	vmovq	xmm1, rdi
	vmovq	xmm2, rbx
	vpunpcklqdq	xmm1, xmm2, xmm1        # xmm1 = xmm2[0],xmm1[0]
	vmovss	xmm2, dword ptr [rdx + 4*rax + 60] # xmm2 = mem[0],zero,zero,zero
	vsubss	xmm3, xmm2, xmm0
	vcvttss2si	rsi, xmm3
	xor	rsi, r11
	vcvttss2si	rdi, xmm2
	vucomiss	xmm2, xmm0
	cmovae	rdi, rsi
	vmovq	xmm2, rdi
	vmovss	xmm3, dword ptr [rdx + 4*rax + 56] # xmm3 = mem[0],zero,zero,zero
	vsubss	xmm4, xmm3, xmm0
	vcvttss2si	rsi, xmm4
	xor	rsi, r11
	vcvttss2si	rdi, xmm3
	vucomiss	xmm3, xmm0
	cmovae	rdi, rsi
	vmovq	xmm3, rdi
	vpunpcklqdq	xmm2, xmm3, xmm2        # xmm2 = xmm3[0],xmm2[0]
	vmovdqu	xmmword ptr [rcx + 8*rax + 112], xmm2
	vmovdqu	xmmword ptr [rcx + 8*rax + 96], xmm1
	add	rax, 16
	add	r10, 4
	jne	.LBB0_644
.LBB0_645:
	test	r8, r8
	je	.LBB0_648
# %bb.646:
	shl	rax, 2
	neg	r8
	vmovss	xmm0, dword ptr [rip + .LCPI0_1] # xmm0 = mem[0],zero,zero,zero
	movabs	r10, -9223372036854775808
.LBB0_647:                              # =>This Inner Loop Header: Depth=1
	vmovss	xmm1, dword ptr [rdx + rax + 4] # xmm1 = mem[0],zero,zero,zero
	vsubss	xmm2, xmm1, xmm0
	vcvttss2si	rsi, xmm2
	xor	rsi, r10
	vcvttss2si	rbx, xmm1
	vucomiss	xmm1, xmm0
	cmovae	rbx, rsi
	vmovss	xmm1, dword ptr [rdx + rax]     # xmm1 = mem[0],zero,zero,zero
	vsubss	xmm2, xmm1, xmm0
	vcvttss2si	rsi, xmm2
	xor	rsi, r10
	vcvttss2si	rdi, xmm1
	vucomiss	xmm1, xmm0
	cmovae	rdi, rsi
	vmovq	xmm1, rbx
	vmovq	xmm2, rdi
	vpunpcklqdq	xmm1, xmm2, xmm1        # xmm1 = xmm2[0],xmm1[0]
	vmovss	xmm2, dword ptr [rdx + rax + 12] # xmm2 = mem[0],zero,zero,zero
	vsubss	xmm3, xmm2, xmm0
	vcvttss2si	rsi, xmm3
	xor	rsi, r10
	vcvttss2si	rdi, xmm2
	vucomiss	xmm2, xmm0
	cmovae	rdi, rsi
	vmovq	xmm2, rdi
	vmovss	xmm3, dword ptr [rdx + rax + 8] # xmm3 = mem[0],zero,zero,zero
	vsubss	xmm4, xmm3, xmm0
	vcvttss2si	rsi, xmm4
	xor	rsi, r10
	vcvttss2si	rdi, xmm3
	vucomiss	xmm3, xmm0
	cmovae	rdi, rsi
	vmovq	xmm3, rdi
	vpunpcklqdq	xmm2, xmm3, xmm2        # xmm2 = xmm3[0],xmm2[0]
	vmovdqu	xmmword ptr [rcx + 2*rax + 16], xmm2
	vmovdqu	xmmword ptr [rcx + 2*rax], xmm1
	add	rax, 16
	inc	r8
	jne	.LBB0_647
.LBB0_648:
	cmp	r14, r9
	je	.LBB0_1031
.LBB0_649:
	vmovss	xmm0, dword ptr [rip + .LCPI0_1] # xmm0 = mem[0],zero,zero,zero
	movabs	rax, -9223372036854775808
.LBB0_650:                              # =>This Inner Loop Header: Depth=1
	vmovss	xmm1, dword ptr [rdx + 4*r14]   # xmm1 = mem[0],zero,zero,zero
	vsubss	xmm2, xmm1, xmm0
	vcvttss2si	rsi, xmm2
	xor	rsi, rax
	vcvttss2si	rdi, xmm1
	vucomiss	xmm0, xmm1
	cmovbe	rdi, rsi
	mov	qword ptr [rcx + 8*r14], rdi
	add	r14, 1
	cmp	r9, r14
	jne	.LBB0_650
	jmp	.LBB0_1031
.LBB0_676:
	and	rdi, -4
	neg	rdi
	xor	eax, eax
.LBB0_677:                              # =>This Inner Loop Header: Depth=1
	vmovups	ymm0, ymmword ptr [rdx + 2*rax]
	vmovups	ymm1, ymmword ptr [rdx + 2*rax + 32]
	vmovups	ymmword ptr [rcx + 2*rax], ymm0
	vmovups	ymmword ptr [rcx + 2*rax + 32], ymm1
	vmovups	ymm0, ymmword ptr [rdx + 2*rax + 64]
	vmovups	ymm1, ymmword ptr [rdx + 2*rax + 96]
	vmovups	ymmword ptr [rcx + 2*rax + 64], ymm0
	vmovups	ymmword ptr [rcx + 2*rax + 96], ymm1
	vmovups	ymm0, ymmword ptr [rdx + 2*rax + 128]
	vmovups	ymm1, ymmword ptr [rdx + 2*rax + 160]
	vmovups	ymmword ptr [rcx + 2*rax + 128], ymm0
	vmovups	ymmword ptr [rcx + 2*rax + 160], ymm1
	vmovupd	ymm0, ymmword ptr [rdx + 2*rax + 192]
	vmovupd	ymm1, ymmword ptr [rdx + 2*rax + 224]
	vmovupd	ymmword ptr [rcx + 2*rax + 192], ymm0
	vmovupd	ymmword ptr [rcx + 2*rax + 224], ymm1
	sub	rax, -128
	add	rdi, 4
	jne	.LBB0_677
.LBB0_678:
	test	r8, r8
	je	.LBB0_681
# %bb.679:
	add	rax, rax
	add	rax, 32
	neg	r8
.LBB0_680:                              # =>This Inner Loop Header: Depth=1
	vmovupd	ymm0, ymmword ptr [rdx + rax - 32]
	vmovupd	ymm1, ymmword ptr [rdx + rax]
	vmovupd	ymmword ptr [rcx + rax - 32], ymm0
	vmovupd	ymmword ptr [rcx + rax], ymm1
	add	rax, 64
	inc	r8
	jne	.LBB0_680
.LBB0_681:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_682
.LBB0_686:
	and	rdi, -4
	neg	rdi
	xor	eax, eax
.LBB0_687:                              # =>This Inner Loop Header: Depth=1
	vmovups	ymm0, ymmword ptr [rdx + 2*rax]
	vmovups	ymm1, ymmword ptr [rdx + 2*rax + 32]
	vmovups	ymmword ptr [rcx + 2*rax], ymm0
	vmovups	ymmword ptr [rcx + 2*rax + 32], ymm1
	vmovups	ymm0, ymmword ptr [rdx + 2*rax + 64]
	vmovups	ymm1, ymmword ptr [rdx + 2*rax + 96]
	vmovups	ymmword ptr [rcx + 2*rax + 64], ymm0
	vmovups	ymmword ptr [rcx + 2*rax + 96], ymm1
	vmovups	ymm0, ymmword ptr [rdx + 2*rax + 128]
	vmovups	ymm1, ymmword ptr [rdx + 2*rax + 160]
	vmovups	ymmword ptr [rcx + 2*rax + 128], ymm0
	vmovups	ymmword ptr [rcx + 2*rax + 160], ymm1
	vmovupd	ymm0, ymmword ptr [rdx + 2*rax + 192]
	vmovupd	ymm1, ymmword ptr [rdx + 2*rax + 224]
	vmovupd	ymmword ptr [rcx + 2*rax + 192], ymm0
	vmovupd	ymmword ptr [rcx + 2*rax + 224], ymm1
	sub	rax, -128
	add	rdi, 4
	jne	.LBB0_687
.LBB0_688:
	test	r8, r8
	je	.LBB0_691
# %bb.689:
	add	rax, rax
	add	rax, 32
	neg	r8
.LBB0_690:                              # =>This Inner Loop Header: Depth=1
	vmovupd	ymm0, ymmword ptr [rdx + rax - 32]
	vmovupd	ymm1, ymmword ptr [rdx + rax]
	vmovupd	ymmword ptr [rcx + rax - 32], ymm0
	vmovupd	ymmword ptr [rcx + rax], ymm1
	add	rax, 64
	inc	r8
	jne	.LBB0_690
.LBB0_691:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_692
.LBB0_657:
	and	r10, -4
	neg	r10
	xor	eax, eax
	vpbroadcastq	ymm0, qword ptr [rip + .LCPI0_5] # ymm0 = [1,1,1,1]
.LBB0_658:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm1, ymmword ptr [rdx + 8*rax]
	vpand	ymm2, ymm1, ymm0
	vpsrlq	ymm3, ymm1, 1
	vpor	ymm2, ymm3, ymm2
	vblendvpd	ymm1, ymm1, ymm2, ymm1
	vpextrq	rdi, xmm1, 1
	vcvtsi2ss	xmm2, xmm5, rdi
	vmovq	rdi, xmm1
	vcvtsi2ss	xmm3, xmm5, rdi
	vextracti128	xmm1, ymm1, 1
	vmovq	rdi, xmm1
	vcvtsi2ss	xmm4, xmm5, rdi
	vinsertps	xmm2, xmm3, xmm2, 16    # xmm2 = xmm3[0],xmm2[0],xmm3[2,3]
	vpextrq	rdi, xmm1, 1
	vinsertps	xmm1, xmm2, xmm4, 32    # xmm1 = xmm2[0,1],xmm4[0],xmm2[3]
	vcvtsi2ss	xmm2, xmm5, rdi
	vinsertps	xmm1, xmm1, xmm2, 48    # xmm1 = xmm1[0,1,2],xmm2[0]
	vmovdqu	xmm2, xmmword ptr [rdx + 8*rax]
	vpackssdw	xmm2, xmm2, xmmword ptr [rdx + 8*rax + 16]
	vaddps	xmm3, xmm1, xmm1
	vblendvps	xmm1, xmm1, xmm3, xmm2
	vmovups	xmmword ptr [rcx + 4*rax], xmm1
	vmovdqu	ymm1, ymmword ptr [rdx + 8*rax + 32]
	vpand	ymm2, ymm1, ymm0
	vpsrlq	ymm3, ymm1, 1
	vpor	ymm2, ymm3, ymm2
	vblendvpd	ymm1, ymm1, ymm2, ymm1
	vpextrq	rdi, xmm1, 1
	vcvtsi2ss	xmm2, xmm5, rdi
	vmovq	rdi, xmm1
	vcvtsi2ss	xmm3, xmm5, rdi
	vextracti128	xmm1, ymm1, 1
	vmovq	rdi, xmm1
	vcvtsi2ss	xmm4, xmm5, rdi
	vinsertps	xmm2, xmm3, xmm2, 16    # xmm2 = xmm3[0],xmm2[0],xmm3[2,3]
	vpextrq	rdi, xmm1, 1
	vinsertps	xmm1, xmm2, xmm4, 32    # xmm1 = xmm2[0,1],xmm4[0],xmm2[3]
	vcvtsi2ss	xmm2, xmm5, rdi
	vinsertps	xmm1, xmm1, xmm2, 48    # xmm1 = xmm1[0,1,2],xmm2[0]
	vmovdqu	xmm2, xmmword ptr [rdx + 8*rax + 32]
	vpackssdw	xmm2, xmm2, xmmword ptr [rdx + 8*rax + 48]
	vaddps	xmm3, xmm1, xmm1
	vblendvps	xmm1, xmm1, xmm3, xmm2
	vmovups	xmmword ptr [rcx + 4*rax + 16], xmm1
	vmovdqu	ymm1, ymmword ptr [rdx + 8*rax + 64]
	vpand	ymm2, ymm1, ymm0
	vpsrlq	ymm3, ymm1, 1
	vpor	ymm2, ymm3, ymm2
	vblendvpd	ymm1, ymm1, ymm2, ymm1
	vpextrq	rdi, xmm1, 1
	vcvtsi2ss	xmm2, xmm5, rdi
	vmovq	rdi, xmm1
	vcvtsi2ss	xmm3, xmm5, rdi
	vextracti128	xmm1, ymm1, 1
	vmovq	rdi, xmm1
	vcvtsi2ss	xmm4, xmm5, rdi
	vinsertps	xmm2, xmm3, xmm2, 16    # xmm2 = xmm3[0],xmm2[0],xmm3[2,3]
	vpextrq	rdi, xmm1, 1
	vinsertps	xmm1, xmm2, xmm4, 32    # xmm1 = xmm2[0,1],xmm4[0],xmm2[3]
	vcvtsi2ss	xmm2, xmm5, rdi
	vinsertps	xmm1, xmm1, xmm2, 48    # xmm1 = xmm1[0,1,2],xmm2[0]
	vmovdqu	xmm2, xmmword ptr [rdx + 8*rax + 64]
	vpackssdw	xmm2, xmm2, xmmword ptr [rdx + 8*rax + 80]
	vaddps	xmm3, xmm1, xmm1
	vblendvps	xmm1, xmm1, xmm3, xmm2
	vmovups	xmmword ptr [rcx + 4*rax + 32], xmm1
	vmovdqu	ymm1, ymmword ptr [rdx + 8*rax + 96]
	vpand	ymm2, ymm1, ymm0
	vpsrlq	ymm3, ymm1, 1
	vpor	ymm2, ymm3, ymm2
	vblendvpd	ymm1, ymm1, ymm2, ymm1
	vpextrq	rdi, xmm1, 1
	vcvtsi2ss	xmm2, xmm5, rdi
	vmovq	rdi, xmm1
	vcvtsi2ss	xmm3, xmm5, rdi
	vextracti128	xmm1, ymm1, 1
	vpextrq	r11, xmm1, 1
	vmovq	rdi, xmm1
	vcvtsi2ss	xmm1, xmm5, rdi
	vinsertps	xmm2, xmm3, xmm2, 16    # xmm2 = xmm3[0],xmm2[0],xmm3[2,3]
	vcvtsi2ss	xmm3, xmm5, r11
	vinsertps	xmm1, xmm2, xmm1, 32    # xmm1 = xmm2[0,1],xmm1[0],xmm2[3]
	vinsertps	xmm1, xmm1, xmm3, 48    # xmm1 = xmm1[0,1,2],xmm3[0]
	vaddps	xmm2, xmm1, xmm1
	vmovdqu	xmm3, xmmword ptr [rdx + 8*rax + 96]
	vpackssdw	xmm3, xmm3, xmmword ptr [rdx + 8*rax + 112]
	vblendvps	xmm1, xmm1, xmm2, xmm3
	vmovups	xmmword ptr [rcx + 4*rax + 48], xmm1
	add	rax, 16
	add	r10, 4
	jne	.LBB0_658
.LBB0_659:
	test	r8, r8
	je	.LBB0_662
# %bb.660:
	shl	rax, 2
	neg	r8
	vpbroadcastq	ymm0, qword ptr [rip + .LCPI0_5] # ymm0 = [1,1,1,1]
.LBB0_661:                              # =>This Inner Loop Header: Depth=1
	vmovdqu	ymm1, ymmword ptr [rdx + 2*rax]
	vpand	ymm2, ymm1, ymm0
	vpsrlq	ymm3, ymm1, 1
	vpor	ymm2, ymm3, ymm2
	vblendvpd	ymm1, ymm1, ymm2, ymm1
	vpextrq	rdi, xmm1, 1
	vcvtsi2ss	xmm2, xmm5, rdi
	vmovq	rdi, xmm1
	vcvtsi2ss	xmm3, xmm5, rdi
	vextracti128	xmm1, ymm1, 1
	vpextrq	r10, xmm1, 1
	vmovq	rdi, xmm1
	vcvtsi2ss	xmm1, xmm5, rdi
	vinsertps	xmm2, xmm3, xmm2, 16    # xmm2 = xmm3[0],xmm2[0],xmm3[2,3]
	vcvtsi2ss	xmm3, xmm5, r10
	vinsertps	xmm1, xmm2, xmm1, 32    # xmm1 = xmm2[0,1],xmm1[0],xmm2[3]
	vinsertps	xmm1, xmm1, xmm3, 48    # xmm1 = xmm1[0,1,2],xmm3[0]
	vaddps	xmm2, xmm1, xmm1
	vmovdqu	xmm3, xmmword ptr [rdx + 2*rax]
	vpackssdw	xmm3, xmm3, xmmword ptr [rdx + 2*rax + 16]
	vblendvps	xmm1, xmm1, xmm2, xmm3
	vmovups	xmmword ptr [rcx + rax], xmm1
	add	rax, 16
	inc	r8
	jne	.LBB0_661
.LBB0_662:
	cmp	rsi, r9
	jne	.LBB0_665
	jmp	.LBB0_1031
.LBB0_663:                              #   in Loop: Header=BB0_665 Depth=1
	vcvtsi2ss	xmm0, xmm5, rax
	vmovss	dword ptr [rcx + 4*rsi], xmm0
	add	rsi, 1
	cmp	r9, rsi
	je	.LBB0_1031
.LBB0_665:                              # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rdx + 8*rsi]
	test	rax, rax
	jns	.LBB0_663
# %bb.666:                              #   in Loop: Header=BB0_665 Depth=1
	mov	rdi, rax
	shr	rdi
	and	eax, 1
	or	rax, rdi
	vcvtsi2ss	xmm0, xmm5, rax
	vaddss	xmm0, xmm0, xmm0
	vmovss	dword ptr [rcx + 4*rsi], xmm0
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_665
	jmp	.LBB0_1031
.LBB0_706:
	xor	edi, edi
.LBB0_707:
	test	r8b, 1
	je	.LBB0_709
# %bb.708:
	vpmovsxbw	ymm0, xmmword ptr [rdx + rdi]
	vpmovsxbw	ymm1, xmmword ptr [rdx + rdi + 16]
	vpmovsxbw	ymm2, xmmword ptr [rdx + rdi + 32]
	vpmovsxbw	ymm3, xmmword ptr [rdx + rdi + 48]
	vmovdqu	ymmword ptr [rcx + 2*rdi], ymm0
	vmovdqu	ymmword ptr [rcx + 2*rdi + 32], ymm1
	vmovdqu	ymmword ptr [rcx + 2*rdi + 64], ymm2
	vmovdqu	ymmword ptr [rcx + 2*rdi + 96], ymm3
.LBB0_709:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_710
.LBB0_714:
	xor	edi, edi
.LBB0_715:
	test	r8b, 1
	je	.LBB0_717
# %bb.716:
	vpmovzxbw	ymm0, xmmword ptr [rdx + rdi] # ymm0 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero,mem[8],zero,mem[9],zero,mem[10],zero,mem[11],zero,mem[12],zero,mem[13],zero,mem[14],zero,mem[15],zero
	vpmovzxbw	ymm1, xmmword ptr [rdx + rdi + 16] # ymm1 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero,mem[8],zero,mem[9],zero,mem[10],zero,mem[11],zero,mem[12],zero,mem[13],zero,mem[14],zero,mem[15],zero
	vpmovzxbw	ymm2, xmmword ptr [rdx + rdi + 32] # ymm2 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero,mem[8],zero,mem[9],zero,mem[10],zero,mem[11],zero,mem[12],zero,mem[13],zero,mem[14],zero,mem[15],zero
	vpmovzxbw	ymm3, xmmword ptr [rdx + rdi + 48] # ymm3 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero,mem[8],zero,mem[9],zero,mem[10],zero,mem[11],zero,mem[12],zero,mem[13],zero,mem[14],zero,mem[15],zero
	vmovdqu	ymmword ptr [rcx + 2*rdi], ymm0
	vmovdqu	ymmword ptr [rcx + 2*rdi + 32], ymm1
	vmovdqu	ymmword ptr [rcx + 2*rdi + 64], ymm2
	vmovdqu	ymmword ptr [rcx + 2*rdi + 96], ymm3
.LBB0_717:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_718
.LBB0_722:
	xor	edi, edi
.LBB0_723:
	test	r8b, 1
	je	.LBB0_725
# %bb.724:
	vpmovsxbq	ymm0, dword ptr [rdx + rdi]
	vpmovsxbq	ymm1, dword ptr [rdx + rdi + 4]
	vpmovsxbq	ymm2, dword ptr [rdx + rdi + 8]
	vpmovsxbq	ymm3, dword ptr [rdx + rdi + 12]
	vmovdqu	ymmword ptr [rcx + 8*rdi], ymm0
	vmovdqu	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovdqu	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovdqu	ymmword ptr [rcx + 8*rdi + 96], ymm3
.LBB0_725:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_726
.LBB0_730:
	xor	edi, edi
.LBB0_731:
	test	r8b, 1
	je	.LBB0_733
# %bb.732:
	vmovupd	ymm0, ymmword ptr [rdx + 8*rdi]
	vmovupd	ymm1, ymmword ptr [rdx + 8*rdi + 32]
	vmovupd	ymm2, ymmword ptr [rdx + 8*rdi + 64]
	vmovupd	ymm3, ymmword ptr [rdx + 8*rdi + 96]
	vmovupd	ymmword ptr [rcx + 8*rdi], ymm0
	vmovupd	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 96], ymm3
.LBB0_733:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_734
.LBB0_738:
	xor	edi, edi
.LBB0_739:
	test	r8b, 1
	je	.LBB0_741
# %bb.740:
	vpmovzxbq	ymm0, dword ptr [rdx + rdi] # ymm0 = mem[0],zero,zero,zero,zero,zero,zero,zero,mem[1],zero,zero,zero,zero,zero,zero,zero,mem[2],zero,zero,zero,zero,zero,zero,zero,mem[3],zero,zero,zero,zero,zero,zero,zero
	vpmovzxbq	ymm1, dword ptr [rdx + rdi + 4] # ymm1 = mem[0],zero,zero,zero,zero,zero,zero,zero,mem[1],zero,zero,zero,zero,zero,zero,zero,mem[2],zero,zero,zero,zero,zero,zero,zero,mem[3],zero,zero,zero,zero,zero,zero,zero
	vpmovzxbq	ymm2, dword ptr [rdx + rdi + 8] # ymm2 = mem[0],zero,zero,zero,zero,zero,zero,zero,mem[1],zero,zero,zero,zero,zero,zero,zero,mem[2],zero,zero,zero,zero,zero,zero,zero,mem[3],zero,zero,zero,zero,zero,zero,zero
	vpmovzxbq	ymm3, dword ptr [rdx + rdi + 12] # ymm3 = mem[0],zero,zero,zero,zero,zero,zero,zero,mem[1],zero,zero,zero,zero,zero,zero,zero,mem[2],zero,zero,zero,zero,zero,zero,zero,mem[3],zero,zero,zero,zero,zero,zero,zero
	vmovdqu	ymmword ptr [rcx + 8*rdi], ymm0
	vmovdqu	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovdqu	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovdqu	ymmword ptr [rcx + 8*rdi + 96], ymm3
.LBB0_741:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_742
.LBB0_696:
	xor	edi, edi
.LBB0_697:
	test	r8b, 1
	je	.LBB0_699
# %bb.698:
	vcvttpd2dq	xmm0, ymmword ptr [rdx + 8*rdi]
	vcvttpd2dq	xmm1, ymmword ptr [rdx + 8*rdi + 32]
	vcvttpd2dq	xmm2, ymmword ptr [rdx + 8*rdi + 64]
	vcvttpd2dq	xmm3, ymmword ptr [rdx + 8*rdi + 96]
	vmovupd	xmmword ptr [rcx + 4*rdi], xmm0
	vmovupd	xmmword ptr [rcx + 4*rdi + 16], xmm1
	vmovupd	xmmword ptr [rcx + 4*rdi + 32], xmm2
	vmovupd	xmmword ptr [rcx + 4*rdi + 48], xmm3
.LBB0_699:
	cmp	rsi, r9
	je	.LBB0_1031
.LBB0_700:                              # =>This Inner Loop Header: Depth=1
	vcvttsd2si	eax, qword ptr [rdx + 8*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_700
	jmp	.LBB0_1031
.LBB0_701:
	xor	edi, edi
.LBB0_702:
	test	r8b, 1
	je	.LBB0_704
# %bb.703:
	vcvttps2dq	ymm0, ymmword ptr [rdx + 4*rdi]
	vcvttps2dq	ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vcvttps2dq	ymm2, ymmword ptr [rdx + 4*rdi + 64]
	vcvttps2dq	ymm3, ymmword ptr [rdx + 4*rdi + 96]
	vmovupd	ymmword ptr [rcx + 4*rdi], ymm0
	vmovupd	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovupd	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovupd	ymmword ptr [rcx + 4*rdi + 96], ymm3
.LBB0_704:
	cmp	rsi, r9
	je	.LBB0_1031
.LBB0_705:                              # =>This Inner Loop Header: Depth=1
	vcvttss2si	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_705
	jmp	.LBB0_1031
.LBB0_847:
	xor	edi, edi
.LBB0_848:
	test	r8b, 1
	je	.LBB0_850
# %bb.849:
	vmovupd	ymm0, ymmword ptr [rdx + 4*rdi]
	vmovupd	ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vmovupd	ymm2, ymmword ptr [rdx + 4*rdi + 64]
	vmovupd	ymm3, ymmword ptr [rdx + 4*rdi + 96]
	vmovupd	ymmword ptr [rcx + 4*rdi], ymm0
	vmovupd	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovupd	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovupd	ymmword ptr [rcx + 4*rdi + 96], ymm3
.LBB0_850:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_851
.LBB0_855:
	xor	edi, edi
.LBB0_856:
	test	r8b, 1
	je	.LBB0_858
# %bb.857:
	vpmovsxbd	ymm0, qword ptr [rdx + rdi]
	vpmovsxbd	ymm1, qword ptr [rdx + rdi + 8]
	vpmovsxbd	ymm2, qword ptr [rdx + rdi + 16]
	vpmovsxbd	ymm3, qword ptr [rdx + rdi + 24]
	vmovdqu	ymmword ptr [rcx + 4*rdi], ymm0
	vmovdqu	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovdqu	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovdqu	ymmword ptr [rcx + 4*rdi + 96], ymm3
.LBB0_858:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_859
.LBB0_746:
	xor	edi, edi
.LBB0_747:
	test	r8b, 1
	je	.LBB0_749
# %bb.748:
	vmovups	xmm0, xmmword ptr [rdx + 4*rdi]
	vbroadcastss	xmm1, dword ptr [rip + .LCPI0_2] # xmm1 = [2.14748365E+9,2.14748365E+9,2.14748365E+9,2.14748365E+9]
	vcmpltps	xmm2, xmm0, xmm1
	vsubps	xmm3, xmm0, xmm1
	vcvttps2dq	xmm3, xmm3
	vbroadcastss	xmm4, dword ptr [rip + .LCPI0_3] # xmm4 = [2147483648,2147483648,2147483648,2147483648]
	vxorps	xmm3, xmm3, xmm4
	vcvttps2dq	xmm0, xmm0
	vblendvps	xmm0, xmm3, xmm0, xmm2
	vmovups	xmm2, xmmword ptr [rdx + 4*rdi + 16]
	vcmpltps	xmm3, xmm2, xmm1
	vsubps	xmm5, xmm2, xmm1
	vcvttps2dq	xmm5, xmm5
	vxorps	xmm5, xmm5, xmm4
	vcvttps2dq	xmm2, xmm2
	vblendvps	xmm2, xmm5, xmm2, xmm3
	vmovups	xmm3, xmmword ptr [rdx + 4*rdi + 32]
	vcmpltps	xmm5, xmm3, xmm1
	vsubps	xmm6, xmm3, xmm1
	vcvttps2dq	xmm6, xmm6
	vxorps	xmm6, xmm6, xmm4
	vcvttps2dq	xmm3, xmm3
	vblendvps	xmm3, xmm6, xmm3, xmm5
	vmovups	xmm5, xmmword ptr [rdx + 4*rdi + 48]
	vcmpltps	xmm6, xmm5, xmm1
	vsubps	xmm1, xmm5, xmm1
	vcvttps2dq	xmm1, xmm1
	vxorps	xmm1, xmm1, xmm4
	vcvttps2dq	xmm4, xmm5
	vblendvps	xmm1, xmm1, xmm4, xmm6
	vmovups	xmmword ptr [rcx + 4*rdi], xmm0
	vmovups	xmmword ptr [rcx + 4*rdi + 16], xmm2
	vmovups	xmmword ptr [rcx + 4*rdi + 32], xmm3
	vmovups	xmmword ptr [rcx + 4*rdi + 48], xmm1
.LBB0_749:
	cmp	rsi, r9
	je	.LBB0_1031
.LBB0_750:                              # =>This Inner Loop Header: Depth=1
	vcvttss2si	rax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_750
	jmp	.LBB0_1031
.LBB0_863:
	xor	edi, edi
.LBB0_864:
	test	r8b, 1
	je	.LBB0_866
# %bb.865:
	vpmovzxbd	ymm0, qword ptr [rdx + rdi] # ymm0 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero,mem[4],zero,zero,zero,mem[5],zero,zero,zero,mem[6],zero,zero,zero,mem[7],zero,zero,zero
	vpmovzxbd	ymm1, qword ptr [rdx + rdi + 8] # ymm1 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero,mem[4],zero,zero,zero,mem[5],zero,zero,zero,mem[6],zero,zero,zero,mem[7],zero,zero,zero
	vpmovzxbd	ymm2, qword ptr [rdx + rdi + 16] # ymm2 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero,mem[4],zero,zero,zero,mem[5],zero,zero,zero,mem[6],zero,zero,zero,mem[7],zero,zero,zero
	vpmovzxbd	ymm3, qword ptr [rdx + rdi + 24] # ymm3 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero,mem[4],zero,zero,zero,mem[5],zero,zero,zero,mem[6],zero,zero,zero,mem[7],zero,zero,zero
	vmovdqu	ymmword ptr [rcx + 4*rdi], ymm0
	vmovdqu	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovdqu	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovdqu	ymmword ptr [rcx + 4*rdi + 96], ymm3
.LBB0_866:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_867
.LBB0_871:
	xor	edi, edi
.LBB0_872:
	test	r8b, 1
	je	.LBB0_874
# %bb.873:
	vmovupd	ymm0, ymmword ptr [rdx + 4*rdi]
	vmovupd	ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vmovupd	ymm2, ymmword ptr [rdx + 4*rdi + 64]
	vmovupd	ymm3, ymmword ptr [rdx + 4*rdi + 96]
	vmovupd	ymmword ptr [rcx + 4*rdi], ymm0
	vmovupd	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovupd	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovupd	ymmword ptr [rcx + 4*rdi + 96], ymm3
.LBB0_874:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_875
.LBB0_751:
	xor	edi, edi
.LBB0_752:
	test	r8b, 1
	je	.LBB0_754
# %bb.753:
	vcvtps2pd	ymm0, xmmword ptr [rdx + 4*rdi]
	vcvtps2pd	ymm1, xmmword ptr [rdx + 4*rdi + 16]
	vcvtps2pd	ymm2, xmmword ptr [rdx + 4*rdi + 32]
	vcvtps2pd	ymm3, xmmword ptr [rdx + 4*rdi + 48]
	vmovupd	ymmword ptr [rcx + 8*rdi], ymm0
	vmovupd	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 96], ymm3
.LBB0_754:
	cmp	rsi, r9
	je	.LBB0_1031
.LBB0_755:                              # =>This Inner Loop Header: Depth=1
	vmovss	xmm0, dword ptr [rdx + 4*rsi]   # xmm0 = mem[0],zero,zero,zero
	vcvtss2sd	xmm0, xmm0, xmm0
	vmovsd	qword ptr [rcx + 8*rsi], xmm0
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_755
	jmp	.LBB0_1031
.LBB0_756:
	xor	edi, edi
.LBB0_757:
	test	r8b, 1
	je	.LBB0_759
# %bb.758:
	vpmovzxdq	ymm0, xmmword ptr [rdx + 4*rdi] # ymm0 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpmovzxdq	ymm1, xmmword ptr [rdx + 4*rdi + 16] # ymm1 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpmovzxdq	ymm2, xmmword ptr [rdx + 4*rdi + 32] # ymm2 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpmovzxdq	ymm3, xmmword ptr [rdx + 4*rdi + 48] # ymm3 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpbroadcastq	ymm4, qword ptr [rip + .LCPI0_6] # ymm4 = [4841369599423283200,4841369599423283200,4841369599423283200,4841369599423283200]
	vpor	ymm0, ymm0, ymm4
	vsubpd	ymm0, ymm0, ymm4
	vpor	ymm1, ymm1, ymm4
	vsubpd	ymm1, ymm1, ymm4
	vpor	ymm2, ymm2, ymm4
	vsubpd	ymm2, ymm2, ymm4
	vpor	ymm3, ymm3, ymm4
	vsubpd	ymm3, ymm3, ymm4
	vmovupd	ymmword ptr [rcx + 8*rdi], ymm0
	vmovupd	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 96], ymm3
.LBB0_759:
	cmp	rsi, r9
	je	.LBB0_1031
.LBB0_760:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 4*rsi]
	vcvtsi2sd	xmm0, xmm5, rax
	vmovsd	qword ptr [rcx + 8*rsi], xmm0
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_760
	jmp	.LBB0_1031
.LBB0_761:
	xor	edi, edi
.LBB0_762:
	test	r8b, 1
	je	.LBB0_764
# %bb.763:
	vmovdqu	ymm0, ymmword ptr [rdx + 8*rdi]
	vmovdqu	ymm1, ymmword ptr [rdx + 8*rdi + 32]
	vmovdqu	ymm2, ymmword ptr [rdx + 8*rdi + 64]
	vmovdqu	ymm3, ymmword ptr [rdx + 8*rdi + 96]
	vxorpd	xmm4, xmm4, xmm4
	vpblendd	ymm5, ymm0, ymm4, 170           # ymm5 = ymm0[0],ymm4[1],ymm0[2],ymm4[3],ymm0[4],ymm4[5],ymm0[6],ymm4[7]
	vpbroadcastq	ymm6, qword ptr [rip + .LCPI0_6] # ymm6 = [4841369599423283200,4841369599423283200,4841369599423283200,4841369599423283200]
	vpor	ymm5, ymm5, ymm6
	vpsrlq	ymm0, ymm0, 32
	vpbroadcastq	ymm7, qword ptr [rip + .LCPI0_7] # ymm7 = [4985484787499139072,4985484787499139072,4985484787499139072,4985484787499139072]
	vpor	ymm0, ymm0, ymm7
	vbroadcastsd	ymm8, qword ptr [rip + .LCPI0_8] # ymm8 = [1.9342813118337666E+25,1.9342813118337666E+25,1.9342813118337666E+25,1.9342813118337666E+25]
	vsubpd	ymm0, ymm0, ymm8
	vaddpd	ymm0, ymm5, ymm0
	vpblendd	ymm5, ymm1, ymm4, 170           # ymm5 = ymm1[0],ymm4[1],ymm1[2],ymm4[3],ymm1[4],ymm4[5],ymm1[6],ymm4[7]
	vpor	ymm5, ymm5, ymm6
	vpsrlq	ymm1, ymm1, 32
	vpor	ymm1, ymm1, ymm7
	vsubpd	ymm1, ymm1, ymm8
	vaddpd	ymm1, ymm5, ymm1
	vpblendd	ymm5, ymm2, ymm4, 170           # ymm5 = ymm2[0],ymm4[1],ymm2[2],ymm4[3],ymm2[4],ymm4[5],ymm2[6],ymm4[7]
	vpor	ymm5, ymm5, ymm6
	vpsrlq	ymm2, ymm2, 32
	vpor	ymm2, ymm2, ymm7
	vsubpd	ymm2, ymm2, ymm8
	vaddpd	ymm2, ymm5, ymm2
	vpblendd	ymm4, ymm3, ymm4, 170           # ymm4 = ymm3[0],ymm4[1],ymm3[2],ymm4[3],ymm3[4],ymm4[5],ymm3[6],ymm4[7]
	vpor	ymm4, ymm4, ymm6
	vpsrlq	ymm3, ymm3, 32
	vpor	ymm3, ymm3, ymm7
	vsubpd	ymm3, ymm3, ymm8
	vaddpd	ymm3, ymm4, ymm3
	vmovupd	ymmword ptr [rcx + 8*rdi], ymm0
	vmovupd	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 96], ymm3
.LBB0_764:
	cmp	rsi, r9
	je	.LBB0_1031
.LBB0_765:
	vmovapd	xmm0, xmmword ptr [rip + .LCPI0_9] # xmm0 = [1127219200,1160773632,0,0]
	vmovapd	xmm1, xmmword ptr [rip + .LCPI0_10] # xmm1 = [4.503599627370496E+15,1.9342813113834067E+25]
.LBB0_766:                              # =>This Inner Loop Header: Depth=1
	vmovsd	xmm2, qword ptr [rdx + 8*rsi]   # xmm2 = mem[0],zero
	vunpcklps	xmm2, xmm2, xmm0        # xmm2 = xmm2[0],xmm0[0],xmm2[1],xmm0[1]
	vsubpd	xmm2, xmm2, xmm1
	vpermilpd	xmm3, xmm2, 1           # xmm3 = xmm2[1,0]
	vaddsd	xmm2, xmm3, xmm2
	vmovsd	qword ptr [rcx + 8*rsi], xmm2
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_766
	jmp	.LBB0_1031
.LBB0_767:
	xor	edi, edi
.LBB0_768:
	test	r8b, 1
	je	.LBB0_770
# %bb.769:
	vpmovzxwd	xmm0, qword ptr [rdx + 2*rdi] # xmm0 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpmovzxwd	xmm1, qword ptr [rdx + 2*rdi + 8] # xmm1 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpmovzxwd	xmm2, qword ptr [rdx + 2*rdi + 16] # xmm2 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vpmovzxwd	xmm3, qword ptr [rdx + 2*rdi + 24] # xmm3 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	vcvtdq2pd	ymm0, xmm0
	vcvtdq2pd	ymm1, xmm1
	vcvtdq2pd	ymm2, xmm2
	vcvtdq2pd	ymm3, xmm3
	vmovupd	ymmword ptr [rcx + 8*rdi], ymm0
	vmovupd	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 96], ymm3
.LBB0_770:
	cmp	rsi, r9
	je	.LBB0_1031
.LBB0_771:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 2*rsi]
	vcvtsi2sd	xmm0, xmm4, eax
	vmovsd	qword ptr [rcx + 8*rsi], xmm0
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_771
	jmp	.LBB0_1031
.LBB0_772:
	xor	edi, edi
.LBB0_773:
	test	r8b, 1
	je	.LBB0_775
# %bb.774:
	vpmovsxwd	xmm0, qword ptr [rdx + 2*rdi]
	vpmovsxwd	xmm1, qword ptr [rdx + 2*rdi + 8]
	vpmovsxwd	xmm2, qword ptr [rdx + 2*rdi + 16]
	vpmovsxwd	xmm3, qword ptr [rdx + 2*rdi + 24]
	vcvtdq2pd	ymm0, xmm0
	vcvtdq2pd	ymm1, xmm1
	vcvtdq2pd	ymm2, xmm2
	vcvtdq2pd	ymm3, xmm3
	vmovupd	ymmword ptr [rcx + 8*rdi], ymm0
	vmovupd	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 96], ymm3
.LBB0_775:
	cmp	rsi, r9
	je	.LBB0_1031
.LBB0_776:                              # =>This Inner Loop Header: Depth=1
	movsx	eax, word ptr [rdx + 2*rsi]
	vcvtsi2sd	xmm0, xmm4, eax
	vmovsd	qword ptr [rcx + 8*rsi], xmm0
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_776
	jmp	.LBB0_1031
.LBB0_777:
	xor	edi, edi
.LBB0_778:
	test	r8b, 1
	je	.LBB0_780
# %bb.779:
	vmovdqu	xmm0, xmmword ptr [rdx + 8*rdi]
	vmovdqu	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	vmovdqu	xmm3, xmmword ptr [rdx + 8*rdi + 32]
	vmovdqu	xmm2, xmmword ptr [rdx + 8*rdi + 48]
	vpextrq	rax, xmm0, 1
	vcvtsi2sd	xmm4, xmm11, rax
	vmovq	rax, xmm0
	vcvtsi2sd	xmm0, xmm11, rax
	vunpcklpd	xmm8, xmm0, xmm4        # xmm8 = xmm0[0],xmm4[0]
	vpextrq	rax, xmm1, 1
	vcvtsi2sd	xmm4, xmm11, rax
	vmovq	rax, xmm1
	vcvtsi2sd	xmm1, xmm11, rax
	vunpcklpd	xmm1, xmm1, xmm4        # xmm1 = xmm1[0],xmm4[0]
	vpextrq	rax, xmm2, 1
	vcvtsi2sd	xmm4, xmm11, rax
	vmovq	rax, xmm2
	vcvtsi2sd	xmm2, xmm11, rax
	vunpcklpd	xmm2, xmm2, xmm4        # xmm2 = xmm2[0],xmm4[0]
	vpextrq	rax, xmm3, 1
	vcvtsi2sd	xmm4, xmm11, rax
	vmovq	rax, xmm3
	vcvtsi2sd	xmm3, xmm11, rax
	vmovdqu	xmm5, xmmword ptr [rdx + 8*rdi + 80]
	vpextrq	rax, xmm5, 1
	vcvtsi2sd	xmm6, xmm11, rax
	vmovq	rax, xmm5
	vcvtsi2sd	xmm5, xmm11, rax
	vmovdqu	xmm7, xmmword ptr [rdx + 8*rdi + 64]
	vpextrq	rax, xmm7, 1
	vcvtsi2sd	xmm0, xmm11, rax
	vunpcklpd	xmm3, xmm3, xmm4        # xmm3 = xmm3[0],xmm4[0]
	vmovq	rax, xmm7
	vcvtsi2sd	xmm4, xmm11, rax
	vunpcklpd	xmm5, xmm5, xmm6        # xmm5 = xmm5[0],xmm6[0]
	vmovdqu	xmm6, xmmword ptr [rdx + 8*rdi + 112]
	vpextrq	rax, xmm6, 1
	vunpcklpd	xmm0, xmm4, xmm0        # xmm0 = xmm4[0],xmm0[0]
	vcvtsi2sd	xmm4, xmm11, rax
	vmovq	rax, xmm6
	vcvtsi2sd	xmm6, xmm11, rax
	vunpcklpd	xmm4, xmm6, xmm4        # xmm4 = xmm6[0],xmm4[0]
	vmovdqu	xmm6, xmmword ptr [rdx + 8*rdi + 96]
	vpextrq	rax, xmm6, 1
	vcvtsi2sd	xmm7, xmm11, rax
	vmovq	rax, xmm6
	vcvtsi2sd	xmm6, xmm11, rax
	vunpcklpd	xmm6, xmm6, xmm7        # xmm6 = xmm6[0],xmm7[0]
	vmovupd	xmmword ptr [rcx + 8*rdi + 16], xmm1
	vmovupd	xmmword ptr [rcx + 8*rdi], xmm8
	vmovupd	xmmword ptr [rcx + 8*rdi + 32], xmm3
	vmovupd	xmmword ptr [rcx + 8*rdi + 48], xmm2
	vmovupd	xmmword ptr [rcx + 8*rdi + 64], xmm0
	vmovupd	xmmword ptr [rcx + 8*rdi + 80], xmm5
	vmovupd	xmmword ptr [rcx + 8*rdi + 96], xmm6
	vmovupd	xmmword ptr [rcx + 8*rdi + 112], xmm4
.LBB0_780:
	cmp	rsi, r9
	je	.LBB0_1031
.LBB0_781:                              # =>This Inner Loop Header: Depth=1
	vcvtsi2sd	xmm0, xmm11, qword ptr [rdx + 8*rsi]
	vmovsd	qword ptr [rcx + 8*rsi], xmm0
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_781
	jmp	.LBB0_1031
.LBB0_782:
	xor	edi, edi
.LBB0_783:
	test	r8b, 1
	je	.LBB0_785
# %bb.784:
	vcvtdq2pd	ymm0, xmmword ptr [rdx + 4*rdi]
	vcvtdq2pd	ymm1, xmmword ptr [rdx + 4*rdi + 16]
	vcvtdq2pd	ymm2, xmmword ptr [rdx + 4*rdi + 32]
	vcvtdq2pd	ymm3, xmmword ptr [rdx + 4*rdi + 48]
	vmovupd	ymmword ptr [rcx + 8*rdi], ymm0
	vmovupd	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 96], ymm3
.LBB0_785:
	cmp	rsi, r9
	je	.LBB0_1031
.LBB0_786:                              # =>This Inner Loop Header: Depth=1
	vcvtsi2sd	xmm0, xmm4, dword ptr [rdx + 4*rsi]
	vmovsd	qword ptr [rcx + 8*rsi], xmm0
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_786
	jmp	.LBB0_1031
.LBB0_879:
	xor	edi, edi
.LBB0_880:
	test	r8b, 1
	je	.LBB0_882
# %bb.881:
	vmovdqa	xmm0, xmmword ptr [rip + .LCPI0_12] # xmm0 = <0,4,8,12,u,u,u,u,u,u,u,u,u,u,u,u>
	vmovdqu	xmm1, xmmword ptr [rdx + 4*rdi]
	vmovdqu	xmm2, xmmword ptr [rdx + 4*rdi + 16]
	vmovdqu	xmm3, xmmword ptr [rdx + 4*rdi + 32]
	vmovdqu	xmm4, xmmword ptr [rdx + 4*rdi + 48]
	vpshufb	xmm2, xmm2, xmm0
	vpshufb	xmm1, xmm1, xmm0
	vpunpckldq	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0],xmm1[1],xmm2[1]
	vpshufb	xmm2, xmm4, xmm0
	vpshufb	xmm3, xmm3, xmm0
	vpunpckldq	xmm2, xmm3, xmm2        # xmm2 = xmm3[0],xmm2[0],xmm3[1],xmm2[1]
	vmovdqu	xmm3, xmmword ptr [rdx + 4*rdi + 80]
	vpshufb	xmm3, xmm3, xmm0
	vmovdqu	xmm4, xmmword ptr [rdx + 4*rdi + 64]
	vpshufb	xmm4, xmm4, xmm0
	vpunpckldq	xmm3, xmm4, xmm3        # xmm3 = xmm4[0],xmm3[0],xmm4[1],xmm3[1]
	vmovdqu	xmm4, xmmword ptr [rdx + 4*rdi + 112]
	vpshufb	xmm4, xmm4, xmm0
	vmovdqu	xmm5, xmmword ptr [rdx + 4*rdi + 96]
	vpshufb	xmm0, xmm5, xmm0
	vpunpckldq	xmm0, xmm0, xmm4        # xmm0 = xmm0[0],xmm4[0],xmm0[1],xmm4[1]
	vinserti128	ymm0, ymm3, xmm0, 1
	vinserti128	ymm1, ymm1, xmm2, 1
	vpunpcklqdq	ymm0, ymm1, ymm0        # ymm0 = ymm1[0],ymm0[0],ymm1[2],ymm0[2]
	vpermq	ymm0, ymm0, 216                 # ymm0 = ymm0[0,2,1,3]
	vmovdqu	ymmword ptr [rcx + rdi], ymm0
.LBB0_882:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_883
.LBB0_887:
	xor	edi, edi
.LBB0_888:
	test	r8b, 1
	je	.LBB0_890
# %bb.889:
	vmovupd	ymm0, ymmword ptr [rdx + rdi]
	vmovupd	ymm1, ymmword ptr [rdx + rdi + 32]
	vmovupd	ymm2, ymmword ptr [rdx + rdi + 64]
	vmovupd	ymm3, ymmword ptr [rdx + rdi + 96]
	vmovupd	ymmword ptr [rcx + rdi], ymm0
	vmovupd	ymmword ptr [rcx + rdi + 32], ymm1
	vmovupd	ymmword ptr [rcx + rdi + 64], ymm2
	vmovupd	ymmword ptr [rcx + rdi + 96], ymm3
.LBB0_890:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_891
.LBB0_895:
	xor	edi, edi
.LBB0_896:
	test	r8b, 1
	je	.LBB0_898
# %bb.897:
	vmovdqa	xmm0, xmmword ptr [rip + .LCPI0_4] # xmm0 = <0,8,u,u,u,u,u,u,u,u,u,u,u,u,u,u>
	vmovdqu	xmm1, xmmword ptr [rdx + 8*rdi]
	vmovdqu	xmm2, xmmword ptr [rdx + 8*rdi + 16]
	vmovdqu	xmm3, xmmword ptr [rdx + 8*rdi + 32]
	vmovdqu	xmm4, xmmword ptr [rdx + 8*rdi + 48]
	vpshufb	xmm2, xmm2, xmm0
	vpshufb	xmm1, xmm1, xmm0
	vpunpcklwd	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0],xmm1[1],xmm2[1],xmm1[2],xmm2[2],xmm1[3],xmm2[3]
	vpshufb	xmm2, xmm4, xmm0
	vpshufb	xmm3, xmm3, xmm0
	vpunpcklwd	xmm2, xmm3, xmm2        # xmm2 = xmm3[0],xmm2[0],xmm3[1],xmm2[1],xmm3[2],xmm2[2],xmm3[3],xmm2[3]
	vpunpckldq	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0],xmm1[1],xmm2[1]
	vmovdqu	xmm2, xmmword ptr [rdx + 8*rdi + 80]
	vpshufb	xmm2, xmm2, xmm0
	vmovdqu	xmm3, xmmword ptr [rdx + 8*rdi + 64]
	vpshufb	xmm3, xmm3, xmm0
	vpunpcklwd	xmm2, xmm3, xmm2        # xmm2 = xmm3[0],xmm2[0],xmm3[1],xmm2[1],xmm3[2],xmm2[2],xmm3[3],xmm2[3]
	vmovdqu	xmm3, xmmword ptr [rdx + 8*rdi + 112]
	vpshufb	xmm3, xmm3, xmm0
	vmovdqu	xmm4, xmmword ptr [rdx + 8*rdi + 96]
	vpshufb	xmm0, xmm4, xmm0
	vpunpcklwd	xmm0, xmm0, xmm3        # xmm0 = xmm0[0],xmm3[0],xmm0[1],xmm3[1],xmm0[2],xmm3[2],xmm0[3],xmm3[3]
	vpunpckldq	xmm0, xmm2, xmm0        # xmm0 = xmm2[0],xmm0[0],xmm2[1],xmm0[1]
	vpunpcklqdq	xmm0, xmm1, xmm0        # xmm0 = xmm1[0],xmm0[0]
	vmovdqu	xmmword ptr [rcx + rdi], xmm0
.LBB0_898:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_899
.LBB0_903:
	xor	edi, edi
.LBB0_904:
	test	r8b, 1
	je	.LBB0_906
# %bb.905:
	vmovdqa	ymm0, ymmword ptr [rip + .LCPI0_16] # ymm0 = [255,255,255,255,255,255,255,255,255,255,255,255,255,255,255,255]
	vpand	ymm1, ymm0, ymmword ptr [rdx + 2*rdi]
	vextracti128	xmm2, ymm1, 1
	vpackuswb	xmm1, xmm1, xmm2
	vpand	ymm2, ymm0, ymmword ptr [rdx + 2*rdi + 32]
	vextracti128	xmm3, ymm2, 1
	vpackuswb	xmm2, xmm2, xmm3
	vpand	ymm3, ymm0, ymmword ptr [rdx + 2*rdi + 64]
	vextracti128	xmm4, ymm3, 1
	vpackuswb	xmm3, xmm3, xmm4
	vpand	ymm0, ymm0, ymmword ptr [rdx + 2*rdi + 96]
	vextracti128	xmm4, ymm0, 1
	vpackuswb	xmm0, xmm0, xmm4
	vmovdqu	xmmword ptr [rcx + rdi], xmm1
	vmovdqu	xmmword ptr [rcx + rdi + 16], xmm2
	vmovdqu	xmmword ptr [rcx + rdi + 32], xmm3
	vmovdqu	xmmword ptr [rcx + rdi + 48], xmm0
.LBB0_906:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_907
.LBB0_911:
	xor	edi, edi
.LBB0_912:
	test	r8b, 1
	je	.LBB0_914
# %bb.913:
	vmovdqa	ymm0, ymmword ptr [rip + .LCPI0_16] # ymm0 = [255,255,255,255,255,255,255,255,255,255,255,255,255,255,255,255]
	vpand	ymm1, ymm0, ymmword ptr [rdx + 2*rdi]
	vextracti128	xmm2, ymm1, 1
	vpackuswb	xmm1, xmm1, xmm2
	vpand	ymm2, ymm0, ymmword ptr [rdx + 2*rdi + 32]
	vextracti128	xmm3, ymm2, 1
	vpackuswb	xmm2, xmm2, xmm3
	vpand	ymm3, ymm0, ymmword ptr [rdx + 2*rdi + 64]
	vextracti128	xmm4, ymm3, 1
	vpackuswb	xmm3, xmm3, xmm4
	vpand	ymm0, ymm0, ymmword ptr [rdx + 2*rdi + 96]
	vextracti128	xmm4, ymm0, 1
	vpackuswb	xmm0, xmm0, xmm4
	vmovdqu	xmmword ptr [rcx + rdi], xmm1
	vmovdqu	xmmword ptr [rcx + rdi + 16], xmm2
	vmovdqu	xmmword ptr [rcx + rdi + 32], xmm3
	vmovdqu	xmmword ptr [rcx + rdi + 48], xmm0
.LBB0_914:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_915
.LBB0_919:
	xor	edi, edi
.LBB0_920:
	test	r8b, 1
	je	.LBB0_922
# %bb.921:
	vmovdqa	xmm0, xmmword ptr [rip + .LCPI0_4] # xmm0 = <0,8,u,u,u,u,u,u,u,u,u,u,u,u,u,u>
	vmovdqu	xmm1, xmmword ptr [rdx + 8*rdi]
	vmovdqu	xmm2, xmmword ptr [rdx + 8*rdi + 16]
	vmovdqu	xmm3, xmmword ptr [rdx + 8*rdi + 32]
	vmovdqu	xmm4, xmmword ptr [rdx + 8*rdi + 48]
	vpshufb	xmm2, xmm2, xmm0
	vpshufb	xmm1, xmm1, xmm0
	vpunpcklwd	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0],xmm1[1],xmm2[1],xmm1[2],xmm2[2],xmm1[3],xmm2[3]
	vpshufb	xmm2, xmm4, xmm0
	vpshufb	xmm3, xmm3, xmm0
	vpunpcklwd	xmm2, xmm3, xmm2        # xmm2 = xmm3[0],xmm2[0],xmm3[1],xmm2[1],xmm3[2],xmm2[2],xmm3[3],xmm2[3]
	vpunpckldq	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0],xmm1[1],xmm2[1]
	vmovdqu	xmm2, xmmword ptr [rdx + 8*rdi + 80]
	vpshufb	xmm2, xmm2, xmm0
	vmovdqu	xmm3, xmmword ptr [rdx + 8*rdi + 64]
	vpshufb	xmm3, xmm3, xmm0
	vpunpcklwd	xmm2, xmm3, xmm2        # xmm2 = xmm3[0],xmm2[0],xmm3[1],xmm2[1],xmm3[2],xmm2[2],xmm3[3],xmm2[3]
	vmovdqu	xmm3, xmmword ptr [rdx + 8*rdi + 112]
	vpshufb	xmm3, xmm3, xmm0
	vmovdqu	xmm4, xmmword ptr [rdx + 8*rdi + 96]
	vpshufb	xmm0, xmm4, xmm0
	vpunpcklwd	xmm0, xmm0, xmm3        # xmm0 = xmm0[0],xmm3[0],xmm0[1],xmm3[1],xmm0[2],xmm3[2],xmm0[3],xmm3[3]
	vpunpckldq	xmm0, xmm2, xmm0        # xmm0 = xmm2[0],xmm0[0],xmm2[1],xmm0[1]
	vpunpcklqdq	xmm0, xmm1, xmm0        # xmm0 = xmm1[0],xmm0[0]
	vmovdqu	xmmword ptr [rcx + rdi], xmm0
.LBB0_922:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_923
.LBB0_927:
	xor	edi, edi
.LBB0_928:
	test	r8b, 1
	je	.LBB0_930
# %bb.929:
	vmovupd	ymm0, ymmword ptr [rdx + rdi]
	vmovupd	ymm1, ymmword ptr [rdx + rdi + 32]
	vmovupd	ymm2, ymmword ptr [rdx + rdi + 64]
	vmovupd	ymm3, ymmword ptr [rdx + rdi + 96]
	vmovupd	ymmword ptr [rcx + rdi], ymm0
	vmovupd	ymmword ptr [rcx + rdi + 32], ymm1
	vmovupd	ymmword ptr [rcx + rdi + 64], ymm2
	vmovupd	ymmword ptr [rcx + rdi + 96], ymm3
.LBB0_930:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_931
.LBB0_935:
	xor	edi, edi
.LBB0_936:
	test	r8b, 1
	je	.LBB0_938
# %bb.937:
	vmovdqa	xmm0, xmmword ptr [rip + .LCPI0_12] # xmm0 = <0,4,8,12,u,u,u,u,u,u,u,u,u,u,u,u>
	vmovdqu	xmm1, xmmword ptr [rdx + 4*rdi]
	vmovdqu	xmm2, xmmword ptr [rdx + 4*rdi + 16]
	vmovdqu	xmm3, xmmword ptr [rdx + 4*rdi + 32]
	vmovdqu	xmm4, xmmword ptr [rdx + 4*rdi + 48]
	vpshufb	xmm2, xmm2, xmm0
	vpshufb	xmm1, xmm1, xmm0
	vpunpckldq	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0],xmm1[1],xmm2[1]
	vpshufb	xmm2, xmm4, xmm0
	vpshufb	xmm3, xmm3, xmm0
	vpunpckldq	xmm2, xmm3, xmm2        # xmm2 = xmm3[0],xmm2[0],xmm3[1],xmm2[1]
	vmovdqu	xmm3, xmmword ptr [rdx + 4*rdi + 80]
	vpshufb	xmm3, xmm3, xmm0
	vmovdqu	xmm4, xmmword ptr [rdx + 4*rdi + 64]
	vpshufb	xmm4, xmm4, xmm0
	vpunpckldq	xmm3, xmm4, xmm3        # xmm3 = xmm4[0],xmm3[0],xmm4[1],xmm3[1]
	vmovdqu	xmm4, xmmword ptr [rdx + 4*rdi + 112]
	vpshufb	xmm4, xmm4, xmm0
	vmovdqu	xmm5, xmmword ptr [rdx + 4*rdi + 96]
	vpshufb	xmm0, xmm5, xmm0
	vpunpckldq	xmm0, xmm0, xmm4        # xmm0 = xmm0[0],xmm4[0],xmm0[1],xmm4[1]
	vinserti128	ymm0, ymm3, xmm0, 1
	vinserti128	ymm1, ymm1, xmm2, 1
	vpunpcklqdq	ymm0, ymm1, ymm0        # ymm0 = ymm1[0],ymm0[0],ymm1[2],ymm0[2]
	vpermq	ymm0, ymm0, 216                 # ymm0 = ymm0[0,2,1,3]
	vmovdqu	ymmword ptr [rcx + rdi], ymm0
.LBB0_938:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_939
.LBB0_943:
	xor	edi, edi
.LBB0_944:
	test	r8b, 1
	je	.LBB0_946
# %bb.945:
	vmovupd	ymm0, ymmword ptr [rdx + 8*rdi]
	vmovupd	ymm1, ymmword ptr [rdx + 8*rdi + 32]
	vmovupd	ymm2, ymmword ptr [rdx + 8*rdi + 64]
	vmovupd	ymm3, ymmword ptr [rdx + 8*rdi + 96]
	vmovupd	ymmword ptr [rcx + 8*rdi], ymm0
	vmovupd	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 96], ymm3
.LBB0_946:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_947
.LBB0_787:
	xor	edi, edi
.LBB0_788:
	test	r8b, 1
	je	.LBB0_790
# %bb.789:
	vcvttpd2dq	xmm0, ymmword ptr [rdx + 8*rdi]
	vcvttpd2dq	xmm1, ymmword ptr [rdx + 8*rdi + 32]
	vcvttpd2dq	xmm2, ymmword ptr [rdx + 8*rdi + 64]
	vcvttpd2dq	xmm3, ymmword ptr [rdx + 8*rdi + 96]
	vinsertf128	ymm2, ymm2, xmm3, 1
	vpackusdw	ymm2, ymm2, ymm0
	vinsertf128	ymm0, ymm0, xmm1, 1
	vpackusdw	ymm0, ymm0, ymm0
	vpunpcklqdq	ymm0, ymm0, ymm2        # ymm0 = ymm0[0],ymm2[0],ymm0[2],ymm2[2]
	vpermq	ymm0, ymm0, 216                 # ymm0 = ymm0[0,2,1,3]
	vmovdqu	ymmword ptr [rcx + 2*rdi], ymm0
.LBB0_790:
	cmp	rsi, r9
	je	.LBB0_1031
.LBB0_791:                              # =>This Inner Loop Header: Depth=1
	vcvttsd2si	eax, qword ptr [rdx + 8*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_791
	jmp	.LBB0_1031
.LBB0_792:
	xor	edi, edi
.LBB0_793:
	test	r8b, 1
	je	.LBB0_795
# %bb.794:
	vcvttpd2dq	xmm0, ymmword ptr [rdx + 8*rdi]
	vcvttpd2dq	xmm1, ymmword ptr [rdx + 8*rdi + 32]
	vcvttpd2dq	xmm2, ymmword ptr [rdx + 8*rdi + 64]
	vcvttpd2dq	xmm3, ymmword ptr [rdx + 8*rdi + 96]
	vinsertf128	ymm2, ymm2, xmm3, 1
	vpackssdw	ymm2, ymm2, ymm0
	vinsertf128	ymm0, ymm0, xmm1, 1
	vpackssdw	ymm0, ymm0, ymm0
	vpunpcklqdq	ymm0, ymm0, ymm2        # ymm0 = ymm0[0],ymm2[0],ymm0[2],ymm2[2]
	vpermq	ymm0, ymm0, 216                 # ymm0 = ymm0[0,2,1,3]
	vmovdqu	ymmword ptr [rcx + 2*rdi], ymm0
.LBB0_795:
	cmp	rsi, r9
	je	.LBB0_1031
.LBB0_796:                              # =>This Inner Loop Header: Depth=1
	vcvttsd2si	eax, qword ptr [rdx + 8*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_796
	jmp	.LBB0_1031
.LBB0_797:
	xor	edi, edi
.LBB0_798:
	test	r8b, 1
	je	.LBB0_800
# %bb.799:
	vcvttps2dq	ymm0, ymmword ptr [rdx + 4*rdi]
	vextracti128	xmm1, ymm0, 1
	vpackusdw	xmm0, xmm0, xmm1
	vcvttps2dq	ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vextracti128	xmm2, ymm1, 1
	vpackusdw	xmm1, xmm1, xmm2
	vcvttps2dq	ymm2, ymmword ptr [rdx + 4*rdi + 64]
	vextracti128	xmm3, ymm2, 1
	vpackusdw	xmm2, xmm2, xmm3
	vcvttps2dq	ymm3, ymmword ptr [rdx + 4*rdi + 96]
	vextracti128	xmm4, ymm3, 1
	vpackusdw	xmm3, xmm3, xmm4
	vmovdqu	xmmword ptr [rcx + 2*rdi], xmm0
	vmovdqu	xmmword ptr [rcx + 2*rdi + 16], xmm1
	vmovdqu	xmmword ptr [rcx + 2*rdi + 32], xmm2
	vmovdqu	xmmword ptr [rcx + 2*rdi + 48], xmm3
.LBB0_800:
	cmp	rsi, r9
	je	.LBB0_1031
.LBB0_801:                              # =>This Inner Loop Header: Depth=1
	vcvttss2si	eax, dword ptr [rdx + 4*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_801
	jmp	.LBB0_1031
.LBB0_802:
	xor	edi, edi
.LBB0_803:
	test	r8b, 1
	je	.LBB0_805
# %bb.804:
	vcvttps2dq	ymm0, ymmword ptr [rdx + 4*rdi]
	vextracti128	xmm1, ymm0, 1
	vpackssdw	xmm0, xmm0, xmm1
	vcvttps2dq	ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vextracti128	xmm2, ymm1, 1
	vpackssdw	xmm1, xmm1, xmm2
	vcvttps2dq	ymm2, ymmword ptr [rdx + 4*rdi + 64]
	vextracti128	xmm3, ymm2, 1
	vpackssdw	xmm2, xmm2, xmm3
	vcvttps2dq	ymm3, ymmword ptr [rdx + 4*rdi + 96]
	vextracti128	xmm4, ymm3, 1
	vpackssdw	xmm3, xmm3, xmm4
	vmovdqu	xmmword ptr [rcx + 2*rdi], xmm0
	vmovdqu	xmmword ptr [rcx + 2*rdi + 16], xmm1
	vmovdqu	xmmword ptr [rcx + 2*rdi + 32], xmm2
	vmovdqu	xmmword ptr [rcx + 2*rdi + 48], xmm3
.LBB0_805:
	cmp	rsi, r9
	je	.LBB0_1031
.LBB0_806:                              # =>This Inner Loop Header: Depth=1
	vcvttss2si	eax, dword ptr [rdx + 4*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_806
	jmp	.LBB0_1031
.LBB0_807:
	xor	edi, edi
.LBB0_808:
	test	r8b, 1
	je	.LBB0_810
# %bb.809:
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 8]
	vmovq	xmm0, rax
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi]
	vmovq	xmm1, rax
	vpunpcklqdq	xmm8, xmm1, xmm0        # xmm8 = xmm1[0],xmm0[0]
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 24]
	vmovq	xmm1, rax
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 16]
	vmovq	xmm2, rax
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 56]
	vpunpcklqdq	xmm1, xmm2, xmm1        # xmm1 = xmm2[0],xmm1[0]
	vcvttsd2si	rbx, qword ptr [rdx + 8*rdi + 48]
	vmovq	xmm2, rax
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 40]
	vmovq	xmm3, rbx
	vcvttsd2si	rbx, qword ptr [rdx + 8*rdi + 32]
	vpunpcklqdq	xmm2, xmm3, xmm2        # xmm2 = xmm3[0],xmm2[0]
	vmovq	xmm3, rax
	vmovq	xmm4, rbx
	vpunpcklqdq	xmm3, xmm4, xmm3        # xmm3 = xmm4[0],xmm3[0]
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 88]
	vmovq	xmm4, rax
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 80]
	vmovq	xmm5, rax
	vpunpcklqdq	xmm4, xmm5, xmm4        # xmm4 = xmm5[0],xmm4[0]
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 72]
	vmovq	xmm5, rax
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 64]
	vmovq	xmm6, rax
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 120]
	vpunpcklqdq	xmm5, xmm6, xmm5        # xmm5 = xmm6[0],xmm5[0]
	vcvttsd2si	rbx, qword ptr [rdx + 8*rdi + 112]
	vmovq	xmm6, rax
	vcvttsd2si	rax, qword ptr [rdx + 8*rdi + 104]
	vmovq	xmm7, rbx
	vcvttsd2si	rbx, qword ptr [rdx + 8*rdi + 96]
	vmovq	xmm0, rax
	vpunpcklqdq	xmm6, xmm7, xmm6        # xmm6 = xmm7[0],xmm6[0]
	vmovq	xmm7, rbx
	vpunpcklqdq	xmm0, xmm7, xmm0        # xmm0 = xmm7[0],xmm0[0]
	vmovdqu	xmmword ptr [rcx + 8*rdi + 16], xmm1
	vmovdqu	xmmword ptr [rcx + 8*rdi], xmm8
	vmovdqu	xmmword ptr [rcx + 8*rdi + 32], xmm3
	vmovdqu	xmmword ptr [rcx + 8*rdi + 48], xmm2
	vmovdqu	xmmword ptr [rcx + 8*rdi + 64], xmm5
	vmovdqu	xmmword ptr [rcx + 8*rdi + 80], xmm4
	vmovdqu	xmmword ptr [rcx + 8*rdi + 96], xmm0
	vmovdqu	xmmword ptr [rcx + 8*rdi + 112], xmm6
.LBB0_810:
	cmp	rsi, r9
	je	.LBB0_1031
.LBB0_811:                              # =>This Inner Loop Header: Depth=1
	vcvttsd2si	rax, qword ptr [rdx + 8*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_811
	jmp	.LBB0_1031
.LBB0_812:
	xor	edi, edi
.LBB0_813:
	test	r8b, 1
	je	.LBB0_815
# %bb.814:
	vcvtpd2ps	xmm0, ymmword ptr [rdx + 8*rdi]
	vcvtpd2ps	xmm1, ymmword ptr [rdx + 8*rdi + 32]
	vcvtpd2ps	xmm2, ymmword ptr [rdx + 8*rdi + 64]
	vcvtpd2ps	xmm3, ymmword ptr [rdx + 8*rdi + 96]
	vmovupd	xmmword ptr [rcx + 4*rdi], xmm0
	vmovupd	xmmword ptr [rcx + 4*rdi + 16], xmm1
	vmovupd	xmmword ptr [rcx + 4*rdi + 32], xmm2
	vmovupd	xmmword ptr [rcx + 4*rdi + 48], xmm3
.LBB0_815:
	cmp	rsi, r9
	je	.LBB0_1031
.LBB0_816:                              # =>This Inner Loop Header: Depth=1
	vmovsd	xmm0, qword ptr [rdx + 8*rsi]   # xmm0 = mem[0],zero
	vcvtsd2ss	xmm0, xmm0, xmm0
	vmovss	dword ptr [rcx + 4*rsi], xmm0
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_816
	jmp	.LBB0_1031
.LBB0_817:
	xor	edi, edi
.LBB0_818:
	test	r8b, 1
	je	.LBB0_820
# %bb.819:
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 4]
	vmovq	xmm0, rax
	vcvttss2si	rax, dword ptr [rdx + 4*rdi]
	vmovq	xmm1, rax
	vpunpcklqdq	xmm8, xmm1, xmm0        # xmm8 = xmm1[0],xmm0[0]
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 12]
	vmovq	xmm1, rax
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 8]
	vmovq	xmm2, rax
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 28]
	vpunpcklqdq	xmm1, xmm2, xmm1        # xmm1 = xmm2[0],xmm1[0]
	vcvttss2si	rbx, dword ptr [rdx + 4*rdi + 24]
	vmovq	xmm2, rax
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 20]
	vmovq	xmm3, rbx
	vcvttss2si	rbx, dword ptr [rdx + 4*rdi + 16]
	vpunpcklqdq	xmm2, xmm3, xmm2        # xmm2 = xmm3[0],xmm2[0]
	vmovq	xmm3, rax
	vmovq	xmm4, rbx
	vpunpcklqdq	xmm3, xmm4, xmm3        # xmm3 = xmm4[0],xmm3[0]
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 44]
	vmovq	xmm4, rax
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 40]
	vmovq	xmm5, rax
	vpunpcklqdq	xmm4, xmm5, xmm4        # xmm4 = xmm5[0],xmm4[0]
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 36]
	vmovq	xmm5, rax
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 32]
	vmovq	xmm6, rax
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 60]
	vpunpcklqdq	xmm5, xmm6, xmm5        # xmm5 = xmm6[0],xmm5[0]
	vcvttss2si	rbx, dword ptr [rdx + 4*rdi + 56]
	vmovq	xmm6, rax
	vcvttss2si	rax, dword ptr [rdx + 4*rdi + 52]
	vmovq	xmm7, rbx
	vcvttss2si	rbx, dword ptr [rdx + 4*rdi + 48]
	vmovq	xmm0, rax
	vpunpcklqdq	xmm6, xmm7, xmm6        # xmm6 = xmm7[0],xmm6[0]
	vmovq	xmm7, rbx
	vpunpcklqdq	xmm0, xmm7, xmm0        # xmm0 = xmm7[0],xmm0[0]
	vmovdqu	xmmword ptr [rcx + 8*rdi + 16], xmm1
	vmovdqu	xmmword ptr [rcx + 8*rdi], xmm8
	vmovdqu	xmmword ptr [rcx + 8*rdi + 32], xmm3
	vmovdqu	xmmword ptr [rcx + 8*rdi + 48], xmm2
	vmovdqu	xmmword ptr [rcx + 8*rdi + 64], xmm5
	vmovdqu	xmmword ptr [rcx + 8*rdi + 80], xmm4
	vmovdqu	xmmword ptr [rcx + 8*rdi + 96], xmm0
	vmovdqu	xmmword ptr [rcx + 8*rdi + 112], xmm6
.LBB0_820:
	cmp	rsi, r9
	je	.LBB0_1031
.LBB0_821:                              # =>This Inner Loop Header: Depth=1
	vcvttss2si	rax, dword ptr [rdx + 4*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_821
	jmp	.LBB0_1031
.LBB0_822:
	xor	edi, edi
.LBB0_823:
	test	r8b, 1
	je	.LBB0_825
# %bb.824:
	vmovdqu	ymm0, ymmword ptr [rdx + 4*rdi]
	vmovdqu	ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vmovdqu	ymm2, ymmword ptr [rdx + 4*rdi + 64]
	vpbroadcastd	ymm3, dword ptr [rip + .LCPI0_13] # ymm3 = [1258291200,1258291200,1258291200,1258291200,1258291200,1258291200,1258291200,1258291200]
	vmovdqu	ymm4, ymmword ptr [rdx + 4*rdi + 96]
	vpblendw	ymm5, ymm0, ymm3, 170           # ymm5 = ymm0[0],ymm3[1],ymm0[2],ymm3[3],ymm0[4],ymm3[5],ymm0[6],ymm3[7],ymm0[8],ymm3[9],ymm0[10],ymm3[11],ymm0[12],ymm3[13],ymm0[14],ymm3[15]
	vpbroadcastd	ymm6, dword ptr [rip + .LCPI0_14] # ymm6 = [1392508928,1392508928,1392508928,1392508928,1392508928,1392508928,1392508928,1392508928]
	vpsrld	ymm0, ymm0, 16
	vpblendw	ymm0, ymm0, ymm6, 170           # ymm0 = ymm0[0],ymm6[1],ymm0[2],ymm6[3],ymm0[4],ymm6[5],ymm0[6],ymm6[7],ymm0[8],ymm6[9],ymm0[10],ymm6[11],ymm0[12],ymm6[13],ymm0[14],ymm6[15]
	vbroadcastss	ymm7, dword ptr [rip + .LCPI0_15] # ymm7 = [5.49764202E+11,5.49764202E+11,5.49764202E+11,5.49764202E+11,5.49764202E+11,5.49764202E+11,5.49764202E+11,5.49764202E+11]
	vsubps	ymm0, ymm0, ymm7
	vaddps	ymm0, ymm5, ymm0
	vpblendw	ymm5, ymm1, ymm3, 170           # ymm5 = ymm1[0],ymm3[1],ymm1[2],ymm3[3],ymm1[4],ymm3[5],ymm1[6],ymm3[7],ymm1[8],ymm3[9],ymm1[10],ymm3[11],ymm1[12],ymm3[13],ymm1[14],ymm3[15]
	vpsrld	ymm1, ymm1, 16
	vpblendw	ymm1, ymm1, ymm6, 170           # ymm1 = ymm1[0],ymm6[1],ymm1[2],ymm6[3],ymm1[4],ymm6[5],ymm1[6],ymm6[7],ymm1[8],ymm6[9],ymm1[10],ymm6[11],ymm1[12],ymm6[13],ymm1[14],ymm6[15]
	vsubps	ymm1, ymm1, ymm7
	vaddps	ymm1, ymm5, ymm1
	vpblendw	ymm5, ymm2, ymm3, 170           # ymm5 = ymm2[0],ymm3[1],ymm2[2],ymm3[3],ymm2[4],ymm3[5],ymm2[6],ymm3[7],ymm2[8],ymm3[9],ymm2[10],ymm3[11],ymm2[12],ymm3[13],ymm2[14],ymm3[15]
	vpsrld	ymm2, ymm2, 16
	vpblendw	ymm2, ymm2, ymm6, 170           # ymm2 = ymm2[0],ymm6[1],ymm2[2],ymm6[3],ymm2[4],ymm6[5],ymm2[6],ymm6[7],ymm2[8],ymm6[9],ymm2[10],ymm6[11],ymm2[12],ymm6[13],ymm2[14],ymm6[15]
	vsubps	ymm2, ymm2, ymm7
	vaddps	ymm2, ymm5, ymm2
	vpblendw	ymm3, ymm4, ymm3, 170           # ymm3 = ymm4[0],ymm3[1],ymm4[2],ymm3[3],ymm4[4],ymm3[5],ymm4[6],ymm3[7],ymm4[8],ymm3[9],ymm4[10],ymm3[11],ymm4[12],ymm3[13],ymm4[14],ymm3[15]
	vpsrld	ymm4, ymm4, 16
	vpblendw	ymm4, ymm4, ymm6, 170           # ymm4 = ymm4[0],ymm6[1],ymm4[2],ymm6[3],ymm4[4],ymm6[5],ymm4[6],ymm6[7],ymm4[8],ymm6[9],ymm4[10],ymm6[11],ymm4[12],ymm6[13],ymm4[14],ymm6[15]
	vsubps	ymm4, ymm4, ymm7
	vaddps	ymm3, ymm3, ymm4
	vmovups	ymmword ptr [rcx + 4*rdi], ymm0
	vmovups	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + 4*rdi + 96], ymm3
.LBB0_825:
	cmp	rsi, r9
	je	.LBB0_1031
.LBB0_826:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 4*rsi]
	vcvtsi2ss	xmm0, xmm8, rax
	vmovss	dword ptr [rcx + 4*rsi], xmm0
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_826
	jmp	.LBB0_1031
.LBB0_827:
	xor	edi, edi
.LBB0_828:
	test	r8b, 1
	je	.LBB0_830
# %bb.829:
	vpmovzxwd	ymm0, xmmword ptr [rdx + 2*rdi] # ymm0 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	vpmovzxwd	ymm1, xmmword ptr [rdx + 2*rdi + 16] # ymm1 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	vpmovzxwd	ymm2, xmmword ptr [rdx + 2*rdi + 32] # ymm2 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	vpmovzxwd	ymm3, xmmword ptr [rdx + 2*rdi + 48] # ymm3 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	vcvtdq2ps	ymm0, ymm0
	vcvtdq2ps	ymm1, ymm1
	vcvtdq2ps	ymm2, ymm2
	vcvtdq2ps	ymm3, ymm3
	vmovups	ymmword ptr [rcx + 4*rdi], ymm0
	vmovups	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + 4*rdi + 96], ymm3
.LBB0_830:
	cmp	rsi, r9
	je	.LBB0_1031
.LBB0_831:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 2*rsi]
	vcvtsi2ss	xmm0, xmm4, eax
	vmovss	dword ptr [rcx + 4*rsi], xmm0
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_831
	jmp	.LBB0_1031
.LBB0_832:
	xor	edi, edi
.LBB0_833:
	test	r8b, 1
	je	.LBB0_835
# %bb.834:
	vpmovsxwd	ymm0, xmmword ptr [rdx + 2*rdi]
	vpmovsxwd	ymm1, xmmword ptr [rdx + 2*rdi + 16]
	vpmovsxwd	ymm2, xmmword ptr [rdx + 2*rdi + 32]
	vpmovsxwd	ymm3, xmmword ptr [rdx + 2*rdi + 48]
	vcvtdq2ps	ymm0, ymm0
	vcvtdq2ps	ymm1, ymm1
	vcvtdq2ps	ymm2, ymm2
	vcvtdq2ps	ymm3, ymm3
	vmovups	ymmword ptr [rcx + 4*rdi], ymm0
	vmovups	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + 4*rdi + 96], ymm3
.LBB0_835:
	cmp	rsi, r9
	je	.LBB0_1031
.LBB0_836:                              # =>This Inner Loop Header: Depth=1
	movsx	eax, word ptr [rdx + 2*rsi]
	vcvtsi2ss	xmm0, xmm4, eax
	vmovss	dword ptr [rcx + 4*rsi], xmm0
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_836
	jmp	.LBB0_1031
.LBB0_837:
	xor	edi, edi
.LBB0_838:
	test	r8b, 1
	je	.LBB0_840
# %bb.839:
	vmovdqu	xmm0, xmmword ptr [rdx + 8*rdi]
	vpextrq	rax, xmm0, 1
	vmovdqu	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	vcvtsi2ss	xmm2, xmm8, rax
	vmovq	rax, xmm0
	vcvtsi2ss	xmm0, xmm8, rax
	vmovq	rax, xmm1
	vcvtsi2ss	xmm3, xmm8, rax
	vpextrq	rax, xmm1, 1
	vcvtsi2ss	xmm1, xmm8, rax
	vmovdqu	xmm4, xmmword ptr [rdx + 8*rdi + 32]
	vmovdqu	xmm5, xmmword ptr [rdx + 8*rdi + 48]
	vpextrq	rax, xmm4, 1
	vinsertps	xmm0, xmm0, xmm2, 16    # xmm0 = xmm0[0],xmm2[0],xmm0[2,3]
	vcvtsi2ss	xmm2, xmm8, rax
	vmovq	rax, xmm4
	vcvtsi2ss	xmm4, xmm8, rax
	vmovq	rax, xmm5
	vcvtsi2ss	xmm6, xmm8, rax
	vinsertps	xmm0, xmm0, xmm3, 32    # xmm0 = xmm0[0,1],xmm3[0],xmm0[3]
	vinsertps	xmm0, xmm0, xmm1, 48    # xmm0 = xmm0[0,1,2],xmm1[0]
	vpextrq	rax, xmm5, 1
	vinsertps	xmm1, xmm4, xmm2, 16    # xmm1 = xmm4[0],xmm2[0],xmm4[2,3]
	vcvtsi2ss	xmm2, xmm8, rax
	vinsertps	xmm1, xmm1, xmm6, 32    # xmm1 = xmm1[0,1],xmm6[0],xmm1[3]
	vmovdqu	xmm3, xmmword ptr [rdx + 8*rdi + 64]
	vpextrq	rax, xmm3, 1
	vcvtsi2ss	xmm4, xmm8, rax
	vmovq	rax, xmm3
	vcvtsi2ss	xmm3, xmm8, rax
	vmovdqu	xmm5, xmmword ptr [rdx + 8*rdi + 80]
	vmovq	rax, xmm5
	vcvtsi2ss	xmm6, xmm8, rax
	vinsertps	xmm1, xmm1, xmm2, 48    # xmm1 = xmm1[0,1,2],xmm2[0]
	vinsertps	xmm2, xmm3, xmm4, 16    # xmm2 = xmm3[0],xmm4[0],xmm3[2,3]
	vpextrq	rax, xmm5, 1
	vinsertps	xmm2, xmm2, xmm6, 32    # xmm2 = xmm2[0,1],xmm6[0],xmm2[3]
	vcvtsi2ss	xmm3, xmm8, rax
	vinsertps	xmm2, xmm2, xmm3, 48    # xmm2 = xmm2[0,1,2],xmm3[0]
	vmovdqu	xmm3, xmmword ptr [rdx + 8*rdi + 96]
	vpextrq	rax, xmm3, 1
	vcvtsi2ss	xmm4, xmm8, rax
	vmovq	rax, xmm3
	vcvtsi2ss	xmm3, xmm8, rax
	vmovdqu	xmm5, xmmword ptr [rdx + 8*rdi + 112]
	vmovq	rax, xmm5
	vcvtsi2ss	xmm6, xmm8, rax
	vinsertps	xmm3, xmm3, xmm4, 16    # xmm3 = xmm3[0],xmm4[0],xmm3[2,3]
	vinsertps	xmm3, xmm3, xmm6, 32    # xmm3 = xmm3[0,1],xmm6[0],xmm3[3]
	vpextrq	rax, xmm5, 1
	vcvtsi2ss	xmm4, xmm8, rax
	vinsertps	xmm3, xmm3, xmm4, 48    # xmm3 = xmm3[0,1,2],xmm4[0]
	vmovups	xmmword ptr [rcx + 4*rdi], xmm0
	vmovups	xmmword ptr [rcx + 4*rdi + 16], xmm1
	vmovups	xmmword ptr [rcx + 4*rdi + 32], xmm2
	vmovups	xmmword ptr [rcx + 4*rdi + 48], xmm3
.LBB0_840:
	cmp	rsi, r9
	je	.LBB0_1031
.LBB0_841:                              # =>This Inner Loop Header: Depth=1
	vcvtsi2ss	xmm0, xmm8, qword ptr [rdx + 8*rsi]
	vmovss	dword ptr [rcx + 4*rsi], xmm0
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_841
	jmp	.LBB0_1031
.LBB0_842:
	xor	edi, edi
.LBB0_843:
	test	r8b, 1
	je	.LBB0_845
# %bb.844:
	vcvtdq2ps	ymm0, ymmword ptr [rdx + 4*rdi]
	vcvtdq2ps	ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vcvtdq2ps	ymm2, ymmword ptr [rdx + 4*rdi + 64]
	vcvtdq2ps	ymm3, ymmword ptr [rdx + 4*rdi + 96]
	vmovups	ymmword ptr [rcx + 4*rdi], ymm0
	vmovups	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + 4*rdi + 96], ymm3
.LBB0_845:
	cmp	rsi, r9
	je	.LBB0_1031
.LBB0_846:                              # =>This Inner Loop Header: Depth=1
	vcvtsi2ss	xmm0, xmm4, dword ptr [rdx + 4*rsi]
	vmovss	dword ptr [rcx + 4*rsi], xmm0
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_846
.LBB0_1031:
	lea	rsp, [rbp - 16]
	pop	rbx
	pop	r14
	pop	rbp
	vzeroupper
	ret
.LBB0_951:
	xor	edi, edi
.LBB0_952:
	test	r8b, 1
	je	.LBB0_954
# %bb.953:
	vmovupd	ymm0, ymmword ptr [rdx + 8*rdi]
	vmovupd	ymm1, ymmword ptr [rdx + 8*rdi + 32]
	vmovupd	ymm2, ymmword ptr [rdx + 8*rdi + 64]
	vmovupd	ymm3, ymmword ptr [rdx + 8*rdi + 96]
	vmovupd	ymmword ptr [rcx + 8*rdi], ymm0
	vmovupd	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 96], ymm3
.LBB0_954:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_955
.LBB0_959:
	xor	edi, edi
.LBB0_960:
	test	r8b, 1
	je	.LBB0_962
# %bb.961:
	vpmovsxbd	xmm0, dword ptr [rdx + rdi]
	vpmovsxbd	xmm1, dword ptr [rdx + rdi + 4]
	vpmovsxbd	xmm2, dword ptr [rdx + rdi + 8]
	vpmovsxbd	xmm3, dword ptr [rdx + rdi + 12]
	vcvtdq2pd	ymm0, xmm0
	vcvtdq2pd	ymm1, xmm1
	vcvtdq2pd	ymm2, xmm2
	vcvtdq2pd	ymm3, xmm3
	vmovupd	ymmword ptr [rcx + 8*rdi], ymm0
	vmovupd	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 96], ymm3
.LBB0_962:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_963
.LBB0_967:
	xor	edi, edi
.LBB0_968:
	test	r8b, 1
	je	.LBB0_970
# %bb.969:
	vpmovzxbd	xmm0, dword ptr [rdx + rdi] # xmm0 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	vpmovzxbd	xmm1, dword ptr [rdx + rdi + 4] # xmm1 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	vpmovzxbd	xmm2, dword ptr [rdx + rdi + 8] # xmm2 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	vpmovzxbd	xmm3, dword ptr [rdx + rdi + 12] # xmm3 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	vcvtdq2pd	ymm0, xmm0
	vcvtdq2pd	ymm1, xmm1
	vcvtdq2pd	ymm2, xmm2
	vcvtdq2pd	ymm3, xmm3
	vmovupd	ymmword ptr [rcx + 8*rdi], ymm0
	vmovupd	ymmword ptr [rcx + 8*rdi + 32], ymm1
	vmovupd	ymmword ptr [rcx + 8*rdi + 64], ymm2
	vmovupd	ymmword ptr [rcx + 8*rdi + 96], ymm3
.LBB0_970:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_971
.LBB0_975:
	xor	edi, edi
.LBB0_976:
	test	r8b, 1
	je	.LBB0_978
# %bb.977:
	vcvttpd2dq	xmm0, ymmword ptr [rdx + 8*rdi]
	vpackssdw	xmm0, xmm0, xmm0
	vpacksswb	xmm0, xmm0, xmm0
	vcvttpd2dq	xmm1, ymmword ptr [rdx + 8*rdi + 32]
	vpackssdw	xmm1, xmm1, xmm1
	vcvttpd2dq	xmm2, ymmword ptr [rdx + 8*rdi + 64]
	vpacksswb	xmm1, xmm1, xmm1
	vpunpckldq	xmm0, xmm0, xmm1        # xmm0 = xmm0[0],xmm1[0],xmm0[1],xmm1[1]
	vpackssdw	xmm1, xmm2, xmm2
	vpacksswb	xmm1, xmm1, xmm1
	vcvttpd2dq	xmm2, ymmword ptr [rdx + 8*rdi + 96]
	vpackssdw	xmm2, xmm2, xmm2
	vpacksswb	xmm2, xmm2, xmm2
	vpunpckldq	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0],xmm1[1],xmm2[1]
	vpunpcklqdq	xmm0, xmm0, xmm1        # xmm0 = xmm0[0],xmm1[0]
	vmovdqu	xmmword ptr [rcx + rdi], xmm0
.LBB0_978:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_979
.LBB0_983:
	xor	edi, edi
.LBB0_984:
	test	r8b, 1
	je	.LBB0_986
# %bb.985:
	vcvttps2dq	ymm0, ymmword ptr [rdx + 4*rdi]
	vextracti128	xmm1, ymm0, 1
	vpackssdw	xmm0, xmm0, xmm1
	vcvttps2dq	ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vextracti128	xmm2, ymm1, 1
	vpackssdw	xmm1, xmm1, xmm2
	vcvttps2dq	ymm2, ymmword ptr [rdx + 4*rdi + 64]
	vextracti128	xmm3, ymm2, 1
	vpackssdw	xmm2, xmm2, xmm3
	vcvttps2dq	ymm3, ymmword ptr [rdx + 4*rdi + 96]
	vextracti128	xmm4, ymm3, 1
	vpackssdw	xmm3, xmm3, xmm4
	vinserti128	ymm2, ymm2, xmm3, 1
	vpacksswb	ymm2, ymm2, ymm0
	vinserti128	ymm0, ymm0, xmm1, 1
	vpacksswb	ymm0, ymm0, ymm0
	vpunpcklqdq	ymm0, ymm0, ymm2        # ymm0 = ymm0[0],ymm2[0],ymm0[2],ymm2[2]
	vpermq	ymm0, ymm0, 216                 # ymm0 = ymm0[0,2,1,3]
	vmovdqu	ymmword ptr [rcx + rdi], ymm0
.LBB0_986:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_987
.LBB0_991:
	xor	edi, edi
.LBB0_992:
	test	r8b, 1
	je	.LBB0_994
# %bb.993:
	vmovupd	ymm0, ymmword ptr [rdx + 4*rdi]
	vmovupd	ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vmovupd	ymm2, ymmword ptr [rdx + 4*rdi + 64]
	vmovupd	ymm3, ymmword ptr [rdx + 4*rdi + 96]
	vmovupd	ymmword ptr [rcx + 4*rdi], ymm0
	vmovupd	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovupd	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovupd	ymmword ptr [rcx + 4*rdi + 96], ymm3
.LBB0_994:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_995
.LBB0_999:
	xor	edi, edi
.LBB0_1000:
	test	r8b, 1
	je	.LBB0_1002
# %bb.1001:
	vpmovsxbd	ymm0, qword ptr [rdx + rdi]
	vpmovsxbd	ymm1, qword ptr [rdx + rdi + 8]
	vpmovsxbd	ymm2, qword ptr [rdx + rdi + 16]
	vpmovsxbd	ymm3, qword ptr [rdx + rdi + 24]
	vcvtdq2ps	ymm0, ymm0
	vcvtdq2ps	ymm1, ymm1
	vcvtdq2ps	ymm2, ymm2
	vcvtdq2ps	ymm3, ymm3
	vmovups	ymmword ptr [rcx + 4*rdi], ymm0
	vmovups	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + 4*rdi + 96], ymm3
.LBB0_1002:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_1003
.LBB0_1007:
	xor	edi, edi
.LBB0_1008:
	test	r8b, 1
	je	.LBB0_1010
# %bb.1009:
	vpmovzxbd	ymm0, qword ptr [rdx + rdi] # ymm0 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero,mem[4],zero,zero,zero,mem[5],zero,zero,zero,mem[6],zero,zero,zero,mem[7],zero,zero,zero
	vpmovzxbd	ymm1, qword ptr [rdx + rdi + 8] # ymm1 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero,mem[4],zero,zero,zero,mem[5],zero,zero,zero,mem[6],zero,zero,zero,mem[7],zero,zero,zero
	vpmovzxbd	ymm2, qword ptr [rdx + rdi + 16] # ymm2 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero,mem[4],zero,zero,zero,mem[5],zero,zero,zero,mem[6],zero,zero,zero,mem[7],zero,zero,zero
	vpmovzxbd	ymm3, qword ptr [rdx + rdi + 24] # ymm3 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero,mem[4],zero,zero,zero,mem[5],zero,zero,zero,mem[6],zero,zero,zero,mem[7],zero,zero,zero
	vcvtdq2ps	ymm0, ymm0
	vcvtdq2ps	ymm1, ymm1
	vcvtdq2ps	ymm2, ymm2
	vcvtdq2ps	ymm3, ymm3
	vmovups	ymmword ptr [rcx + 4*rdi], ymm0
	vmovups	ymmword ptr [rcx + 4*rdi + 32], ymm1
	vmovups	ymmword ptr [rcx + 4*rdi + 64], ymm2
	vmovups	ymmword ptr [rcx + 4*rdi + 96], ymm3
.LBB0_1010:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_1011
.LBB0_1015:
	xor	edi, edi
.LBB0_1016:
	test	r8b, 1
	je	.LBB0_1018
# %bb.1017:
	vcvttpd2dq	xmm0, ymmword ptr [rdx + 8*rdi]
	vpackusdw	xmm0, xmm0, xmm0
	vpackuswb	xmm0, xmm0, xmm0
	vcvttpd2dq	xmm1, ymmword ptr [rdx + 8*rdi + 32]
	vpackusdw	xmm1, xmm1, xmm1
	vcvttpd2dq	xmm2, ymmword ptr [rdx + 8*rdi + 64]
	vpackuswb	xmm1, xmm1, xmm1
	vpunpckldq	xmm0, xmm0, xmm1        # xmm0 = xmm0[0],xmm1[0],xmm0[1],xmm1[1]
	vpackusdw	xmm1, xmm2, xmm2
	vpackuswb	xmm1, xmm1, xmm1
	vcvttpd2dq	xmm2, ymmword ptr [rdx + 8*rdi + 96]
	vpackusdw	xmm2, xmm2, xmm2
	vpackuswb	xmm2, xmm2, xmm2
	vpunpckldq	xmm1, xmm1, xmm2        # xmm1 = xmm1[0],xmm2[0],xmm1[1],xmm2[1]
	vpunpcklqdq	xmm0, xmm0, xmm1        # xmm0 = xmm0[0],xmm1[0]
	vmovdqu	xmmword ptr [rcx + rdi], xmm0
.LBB0_1018:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_1019
.LBB0_1023:
	xor	edi, edi
.LBB0_1024:
	test	r8b, 1
	je	.LBB0_1026
# %bb.1025:
	vcvttps2dq	ymm0, ymmword ptr [rdx + 4*rdi]
	vextracti128	xmm1, ymm0, 1
	vpackssdw	xmm0, xmm0, xmm1
	vcvttps2dq	ymm1, ymmword ptr [rdx + 4*rdi + 32]
	vextracti128	xmm2, ymm1, 1
	vpackssdw	xmm1, xmm1, xmm2
	vcvttps2dq	ymm2, ymmword ptr [rdx + 4*rdi + 64]
	vextracti128	xmm3, ymm2, 1
	vpackssdw	xmm2, xmm2, xmm3
	vcvttps2dq	ymm3, ymmword ptr [rdx + 4*rdi + 96]
	vextracti128	xmm4, ymm3, 1
	vpackssdw	xmm3, xmm3, xmm4
	vinserti128	ymm2, ymm2, xmm3, 1
	vpackuswb	ymm2, ymm2, ymm0
	vinserti128	ymm0, ymm0, xmm1, 1
	vpackuswb	ymm0, ymm0, ymm0
	vpunpcklqdq	ymm0, ymm0, ymm2        # ymm0 = ymm0[0],ymm2[0],ymm0[2],ymm2[2]
	vpermq	ymm0, ymm0, 216                 # ymm0 = ymm0[0,2,1,3]
	vmovdqu	ymmword ptr [rcx + rdi], ymm0
.LBB0_1026:
	cmp	rsi, r9
	je	.LBB0_1031
	jmp	.LBB0_1027
.Lfunc_end0:
	.size	cast_type_numeric_avx2, .Lfunc_end0-cast_type_numeric_avx2
                                        # -- End function
	.ident	"clang version 11.1.0"
	.section	".note.GNU-stack","",@progbits
	.addrsig
